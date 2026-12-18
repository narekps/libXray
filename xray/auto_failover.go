package xray

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/netip"
	"reflect"
	"slices"
	"strings"

	"github.com/xtls/libxray/xray/failover"
	"github.com/xtls/xray-core/app/observatory/burst"
	"github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/extension"
	"github.com/xtls/xray-core/features/routing"
	vless "github.com/xtls/xray-core/proxy/vless/outbound"
)

const autoBalancer = "auto"

var errInstance = errors.New("no matching managed instance")

// UpdateAutoFailoverRequest is both the initial state and a full replacement.
type UpdateAutoFailoverRequest struct {
	InstanceID   string          `json:"instanceId"`
	Sequence     uint64          `json:"sequence"`
	Policy       failover.Policy `json:"policy"`
	NetworkReady bool            `json:"networkReady"`
	NetworkEpoch uint64          `json:"networkEpoch"`
}

type autoFailover struct {
	last      UpdateAutoFailoverRequest
	monitor   *failover.Monitor
	router    *router.Router
	endpoints map[string]netip.Addr
}

func (a *autoFailover) close() {
	if a != nil && a.monitor != nil {
		a.monitor.Close()
	}
}

func installAutoFailover(server *core.Instance, config *core.Config, initial UpdateAutoFailoverRequest) (*autoFailover, error) {
	a := &autoFailover{}
	r, _ := server.GetFeature(routing.RouterType()).(*router.Router)
	observer, _ := server.GetFeature(extension.ObservatoryType()).(*burst.Observer)
	// Profiles with no compatible balancer still start normally, even
	// when a client always sends the initial disabled state.
	if r != nil && observer != nil && autoLeastLoad(config) {
		a.router = r
		a.endpoints = outboundEndpoints(config)
		a.monitor = failover.NewMonitor(server, r, autoBalancer, observer)
		if err := r.SetFlowSink(autoBalancer, a.monitor); err != nil {
			return a, err
		}
		if err := r.SetFlowSelectionPolicy(autoBalancer, a.monitor.PickFlow); err != nil {
			return a, err
		}
	}
	a.apply(initial)
	return a, nil
}

func autoLeastLoad(config *core.Config) bool {
	for _, app := range config.App {
		if app.Type != serial.GetMessageType(&router.Config{}) {
			continue
		}
		msg, err := app.GetInstance()
		if err != nil {
			return false
		}
		for _, rule := range msg.(*router.Config).BalancingRule {
			if rule.Tag == autoBalancer {
				return rule.Strategy == "leastload"
			}
		}
	}
	return false
}

// Use the compiled outbound, including either JSON spelling of VLESS.
// A domain has no literal IP to compare. Never resolve it here.
func outboundEndpoints(config *core.Config) map[string]netip.Addr {
	out := make(map[string]netip.Addr)
	for _, handler := range config.Outbound {
		settings := handler.GetProxySettings()
		if settings.GetType() != serial.GetMessageType(&vless.Config{}) {
			continue
		}
		msg, err := settings.GetInstance()
		if err != nil {
			continue
		}
		ip, _ := netip.AddrFromSlice(msg.(*vless.Config).GetVnext().GetAddress().GetIp())
		out[handler.Tag] = ip.Unmap()
	}
	return out
}

// UpdateAutoFailover accepts only the latest instance's ordered updates.
// An acknowledgement lost in transit can be retried without restarting timers.
func UpdateAutoFailover(update UpdateAutoFailoverRequest) error {
	lockStableInstance()
	defer coreServerMu.Unlock()
	a := livePolicy
	if a == nil || update.InstanceID != a.last.InstanceID {
		return errInstance
	}
	if update.Sequence < a.last.Sequence || update.NetworkEpoch < a.last.NetworkEpoch {
		return errors.New("stale autoFailover update")
	}
	// Delivery order can advance without changing the detector generation.
	if update.NetworkEpoch == a.last.NetworkEpoch && update.NetworkReady == a.last.NetworkReady &&
		reflect.DeepEqual(update.Policy, a.last.Policy) {
		a.last.Sequence = update.Sequence
		return nil
	}
	if update.Sequence == a.last.Sequence {
		return errors.New("conflicting autoFailover update")
	}
	a.apply(update)
	return nil
}

func (a *autoFailover) apply(update UpdateAutoFailoverRequest) {
	// Take ownership of slices and optional fields for asynchronous readers.
	update.Policy.Paths = slices.Clone(update.Policy.Paths)
	for i, p := range update.Policy.Paths {
		if p.Group != nil {
			update.Policy.Paths[i].Group = new(*p.Group)
		}
		if p.Entry != nil {
			update.Policy.Paths[i].Entry = new(*p.Entry)
		}
	}
	update.Policy.Targets = slices.Clone(update.Policy.Targets)
	a.last = update
	if a.monitor != nil {
		policy := validatedPolicy(update.Policy, a.endpoints, a.router.AllowedTags(autoBalancer))
		a.monitor.Update(policy, update.NetworkReady, update.NetworkEpoch)
	}
}

type exitInfo struct {
	group string
	ip    netip.Addr
}

// A contradictory topology turns off observation. Discard individual bad
// targets independently so ordinary verification remains available.
func validatedPolicy(p failover.Policy, endpoints map[string]netip.Addr, allowed []string) failover.Policy {
	off := failover.Policy{V: 1}
	if p.V != 1 || !p.Enabled || len(p.Paths) < 2 || len(p.Paths) > len(allowed) {
		return off
	}
	available := make(map[string]bool, len(allowed))
	for _, tag := range allowed {
		available[tag] = true
	}
	exits := make(map[string]exitInfo)
	for _, path := range p.Paths {
		ip, ok := endpoints[path.Tag]
		if !ok || !available[path.Tag] || strings.TrimSpace(path.Tag) == "" || strings.TrimSpace(path.Exit) == "" ||
			path.Entry != nil && (strings.TrimSpace(*path.Entry) == "" || *path.Entry == path.Exit) ||
			path.Group != nil && strings.TrimSpace(*path.Group) == "" {
			return off
		}
		delete(available, path.Tag)
		var group string
		if path.Group != nil {
			group = *path.Group
		}
		exit, seen := exits[path.Exit]
		if seen && exit.group != group {
			return off
		}
		exit.group = group
		// A relayed path's endpoint is its entry, not its exit.
		if path.Entry == nil && ip.Is4() {
			if exit.ip.IsValid() && exit.ip != ip {
				return off
			}
			exit.ip = ip
		}
		exits[path.Exit] = exit
	}
	usedExits, usedIPs, usedPins := map[string]bool{}, map[string]bool{}, map[string]bool{}
	var targets []failover.Target
	for _, target := range p.Targets {
		exit, ok := exits[target.Exit]
		ip, err := netip.ParseAddr(target.IP)
		if !ok || exit.group == "" || target.Group != exit.group || target.Port != 8443 ||
			err != nil || !publicIPv4(ip) || exit.ip.IsValid() && ip != exit.ip ||
			usedExits[target.Exit] || usedIPs[target.IP] || usedPins[target.SPKI] {
			continue
		}
		pin, err := base64.StdEncoding.Strict().DecodeString(target.SPKI)
		if err != nil || len(pin) != sha256.Size || base64.StdEncoding.EncodeToString(pin) != target.SPKI {
			continue
		}
		usedExits[target.Exit], usedIPs[target.IP], usedPins[target.SPKI] = true, true, true
		targets = append(targets, target)
	}
	if len(targets) < 2 {
		targets = nil
	}
	p.Targets = targets
	return p
}

// IsGlobalUnicast includes private, shared, documentation and reserved space.
var specialIPv4 = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.31.196.0/24"),
	netip.MustParsePrefix("192.52.193.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("192.175.48.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
}

func publicIPv4(ip netip.Addr) bool {
	return ip.Is4() && ip.IsGlobalUnicast() && !ip.IsPrivate() &&
		!slices.ContainsFunc(specialIPv4, func(block netip.Prefix) bool { return block.Contains(ip) })
}
