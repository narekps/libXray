package xray

import (
	"bytes"
	"encoding/base64"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/libxray/xray/failover"
	"github.com/xtls/xray-core/app/observatory/burst"
	"github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/extension"
	routingSession "github.com/xtls/xray-core/features/routing/session"
)

const autoConfig = `{
    "log":{"loglevel":"none"},
    "outbounds":[
        {"tag":"path-a","protocol":"vless","settings":{"vnext":[{"address":"a.invalid","port":443,"users":[{"id":"test-a","encryption":"none"}]}]},"streamSettings":{"security":"tls"}},
        {"tag":"path-b","protocol":"vless","settings":{"address":"192.0.2.3","port":443,"id":"test-b","encryption":"none"},"streamSettings":{"security":"tls"}},
        {"tag":"direct","protocol":"freedom"}
    ],
    "routing":{
        "rules":[{"network":"tcp","balancerTag":"auto"}],
        "balancers":[{"tag":"auto","strategy":{"type":"leastLoad"},"selector":["path-"]}]
    },
    "burstObservatory":{"pingConfig":{"destination":"http://127.0.0.1:1/"}}
}`

func autoUpdate() UpdateAutoFailoverRequest {
	return UpdateAutoFailoverRequest{InstanceID: "instance", Sequence: 1, NetworkReady: true, NetworkEpoch: 1, Policy: failover.Policy{V: 1, Enabled: true, Paths: []failover.Path{
		{Tag: "path-a", Exit: "a", Group: new("one")},
		{Tag: "path-b", Exit: "b", Group: new("two")},
	}}}
}

func startAuto(t *testing.T, u UpdateAutoFailoverRequest) {
	t.Helper()
	require.NoError(t, RunXrayWithAutoFailover(autoConfig, &u))
	t.Cleanup(func() { require.NoError(t, StopXray()) })
	require.NotNil(t, livePolicy.monitor)
	require.Equal(t, map[string]netip.Addr{"path-a": {}, "path-b": netip.MustParseAddr("192.0.2.3")}, livePolicy.endpoints)
	observer := coreServer.GetFeature(extension.ObservatoryType()).(*burst.Observer)
	observer.RecordMeasurement("path-a", time.Millisecond, time.Now())
}

func autoFlow(t *testing.T) *session.Flow {
	t.Helper()
	target := net.TCPDestination(net.LocalHostIP, 80)
	route, err := livePolicy.router.PickRoute(&routingSession.Context{Outbound: &session.Outbound{Target: target}})
	require.NoError(t, err)
	require.Equal(t, "path-a", route.GetOutboundTag())
	ctx := route.(*router.Route).FlowReservation().Bind(t.Context(), route.GetOutboundTag())
	f := session.FlowFromContext(ctx, route.GetOutboundTag())
	require.NotNil(t, f)
	return f
}

func TestAutoFailoverLifecycle(t *testing.T) {
	u := autoUpdate()
	u.InstanceID = " "
	require.Error(t, RunXrayWithAutoFailover(autoConfig, &u))
	require.False(t, GetXrayState())
	u = autoUpdate()
	startAuto(t, u)
	f := autoFlow(t)
	f.Sent()
	require.Equal(t, uint64(1), livePolicy.router.FlowWatermark())
	*u.Policy.Paths[0].Group = "changed"
	require.Error(t, UpdateAutoFailover(u))
	require.NoError(t, UpdateAutoFailover(autoUpdate()))
	u.Sequence++
	u.NetworkEpoch = 0
	require.Error(t, UpdateAutoFailover(u))
	u.NetworkEpoch = 2
	require.NoError(t, UpdateAutoFailover(u))
	f.Finish(nil)
	var wg sync.WaitGroup
	for i := range 12 {
		cmd := u
		cmd.Sequence += uint64(i) + 1
		wg.Go(func() { _ = UpdateAutoFailover(cmd) })
	}
	wg.Go(func() {
		if err := StopXray(); err != nil {
			t.Error(err)
		}
	})
	wg.Wait()
	require.False(t, GetXrayState())
	require.Nil(t, livePolicy)
	require.Error(t, UpdateAutoFailover(u))
	require.NoError(t, RunXray(minimalConfig))
	require.Error(t, UpdateAutoFailover(u))
}

func TestAutoFailoverRequiresLeastLoad(t *testing.T) {
	u := autoUpdate()
	require.NoError(t, RunXrayWithAutoFailover(strings.Replace(autoConfig, "leastLoad", "random", 1), &u))
	t.Cleanup(func() { _ = StopXray() })
	require.Nil(t, livePolicy.monitor)
}

func TestAutoFailoverPolicy(t *testing.T) {
	t.Parallel()
	// Synthetic literals only, never dialled.
	ip := netip.AddrFrom4([4]byte{12, 34, 56, 1})
	other := ip.Next()
	allowed := []string{"path-a", "path-b", "relay"}
	endpoints := map[string]netip.Addr{"path-a": ip, "path-b": {}, "relay": netip.MustParseAddr("192.0.2.1"), "outside": {}}
	pin := func(b byte) string { return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{b}, 32)) }
	policy := func() failover.Policy {
		p := autoUpdate().Policy
		p.Paths = append(p.Paths, failover.Path{Tag: "relay", Entry: new("in"), Exit: "a", Group: new("one")})
		p.Targets = []failover.Target{
			{Exit: "a", Group: "one", IP: ip.String(), Port: 8443, SPKI: pin(1)},
			{Exit: "b", Group: "two", IP: other.String(), Port: 8443, SPKI: pin(2)},
		}
		return p
	}
	validate := func(p failover.Policy) failover.Policy { return validatedPolicy(p, endpoints, allowed) }
	require.Equal(t, policy(), validate(policy()))
	viaOnly := policy()
	viaOnly.Paths = viaOnly.Paths[1:]
	require.Equal(t, viaOnly, validate(viaOnly))
	for name, mutate := range map[string]func(*failover.Policy){
		"version":    func(p *failover.Policy) { p.V = 2 },
		"off":        func(p *failover.Policy) { p.Enabled = false },
		"outside":    func(p *failover.Policy) { p.Paths[0].Tag = "outside" },
		"duplicate":  func(p *failover.Policy) { p.Paths[0].Tag = "path-b" },
		"conflict":   func(p *failover.Policy) { p.Paths[2].Group = nil },
		"empty-exit": func(p *failover.Policy) { p.Paths[0].Exit = "" },
		"same-entry": func(p *failover.Policy) { p.Paths[2].Entry = new("a") },
		"one":        func(p *failover.Policy) { p.Paths = p.Paths[:1] },
	} {
		p := policy()
		mutate(&p)
		require.False(t, validate(p).Enabled, name)
	}
	for name, mutate := range map[string]func([]failover.Target){
		"bad-exit":       func(ts []failover.Target) { ts[0].Exit = "unknown" },
		"wrong-group":    func(ts []failover.Target) { ts[0].Group = "two" },
		"wrong-ip":       func(ts []failover.Target) { ts[0].IP = other.Next().String() },
		"wrong-port":     func(ts []failover.Target) { ts[0].Port = 443 },
		"wrong-pin":      func(ts []failover.Target) { ts[0].SPKI = "YQ==" },
		"newline":        func(ts []failover.Target) { ts[0].SPKI += "\n" },
		"duplicate-pin":  func(ts []failover.Target) { ts[1].SPKI = ts[0].SPKI },
		"duplicate-ip":   func(ts []failover.Target) { ts[1].IP = ts[0].IP },
		"duplicate-exit": func(ts []failover.Target) { ts[1] = ts[0] },
	} {
		p := policy()
		mutate(p.Targets)
		got := validate(p)
		require.True(t, got.Enabled, name)
		require.Empty(t, got.Targets, name)
	}
	p := policy()
	p.Targets = append(p.Targets, p.Targets[0], failover.Target{})
	require.Equal(t, policy(), validate(p))
	for _, special := range []string{"localhost", "0.1.1.1", "10.0.0.1", "100.64.0.1", "127.0.0.1", "169.254.1.1", "172.16.0.1", "192.0.0.9", "192.0.2.1", "192.88.99.1", "192.168.1.1", "198.18.1.1", "198.51.100.1", "203.0.113.1", "224.0.0.1", "240.0.0.1", "255.255.255.255", "::1", "::ffff:" + ip.String()} {
		p := policy()
		p.Targets[1].IP = special
		require.Empty(t, validate(p).Targets, special)
	}
}

type blockingFeature struct{ closing, resume chan struct{} }

func (*blockingFeature) Type() any    { return (*blockingFeature)(nil) }
func (*blockingFeature) Start() error { return nil }
func (f *blockingFeature) Close() error {
	close(f.closing)
	<-f.resume
	return nil
}

func TestAutoFailoverShutdownReservation(t *testing.T) {
	server, err := newXrayInstance(minimalConfig)
	require.NoError(t, err)
	f := &blockingFeature{make(chan struct{}), make(chan struct{})}
	require.NoError(t, server.AddFeature(f))
	require.NoError(t, server.Start())
	coreServerMu.Lock()
	coreServer = server
	coreServerMu.Unlock()
	stopped := make(chan error, 1)
	go func() { stopped <- StopXray() }()
	<-f.closing
	defer func() {
		close(f.resume)
		require.NoError(t, <-stopped)
	}()
	require.True(t, coreServerMu.TryLock(), "Close held the lifecycle mutex")
	coreServerMu.Unlock()
	require.False(t, GetXrayState())
	require.ErrorContains(t, TestXray(minimalConfig), "isolated process")
	_, err = PingBatch([]PingBatchItem{{XrayJSON: minimalConfig}}, 1, "http://127.0.0.1:1/")
	require.ErrorContains(t, err, "isolated process")
}
