package failover

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"syscall"
	"time"

	"github.com/xtls/xray-core/app/observatory/burst"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/outbound"
)

type ranker interface{ RankedTags(string) []string }
type probeSet struct {
	router   ranker
	balancer string
	measure  func(context.Context, string) (time.Duration, error)
	verify   func(context.Context, string, Target) error
}

type targetDial func(context.Context, xnet.Destination) (net.Conn, error)

// newProbes uses the observer's configured GET for ordinary checks. Independent
// checks use the same forced outbound semantics as the core's tagged dialer.
func newProbes(instance *core.Instance, router ranker, balancer string, observer *burst.Observer) probeSet {
	return probeSet{
		router: router, balancer: balancer, measure: observer.MeasureTag,
		verify: func(ctx context.Context, tag string, target Target) error {
			handlers, ok := instance.GetFeature(outbound.ManagerType()).(outbound.Manager)
			if !ok || handlers.GetHandler(tag) == nil {
				return burst.ErrInvalidMeasurement
			}
			return probeTarget(ctx, tag, target, func(ctx context.Context, dest xnet.Destination) (net.Conn, error) {
				return core.Dial(ctx, instance, dest)
			})
		},
	}
}

func probeTarget(ctx context.Context, tag string, target Target, dial targetDial) error {
	addr, err := netip.ParseAddr(target.IP)
	if err != nil || !addr.Is4() || tag == "" || target.Port < 1 || target.Port > 65535 {
		return burst.ErrInvalidMeasurement
	}
	pin, err := base64.StdEncoding.DecodeString(target.SPKI)
	if err != nil || len(pin) != sha256.Size {
		return burst.ErrInvalidMeasurement
	}
	dest := xnet.TCPDestination(xnet.IPAddress(addr.AsSlice()), xnet.Port(target.Port))
	transport := &http.Transport{
		DisableKeepAlives:      true,
		DisableCompression:     true,
		MaxResponseHeaderBytes: 8192,
		DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
			// Use the request lifetime: net/http detaches the dial context.
			forced := session.ContextWithContent(ctx, &session.Content{SkipDNSResolve: true})
			return dial(session.SetForcedOutboundTagToContext(forced, tag), dest)
		},
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			// Self-signed targets use a policy pin instead of the system trust store.
			InsecureSkipVerify: true,
			VerifyConnection: func(state tls.ConnectionState) error {
				if len(state.PeerCertificates) != 1 {
					return burst.ErrInvalidMeasurement
				}
				leaf := state.PeerCertificates[0]
				hash := sha256.Sum256(leaf.RawSubjectPublicKeyInfo)
				now := time.Now()
				if !bytes.Equal(hash[:], pin) || now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) ||
					!bytes.Equal(leaf.RawSubject, leaf.RawIssuer) ||
					leaf.CheckSignature(leaf.SignatureAlgorithm, leaf.RawTBSCertificate, leaf.Signature) != nil {
					return burst.ErrInvalidMeasurement
				}
				return nil
			},
		},
	}
	defer transport.CloseIdleConnections()
	url := "https://" + net.JoinHostPort(target.IP, strconv.Itoa(target.Port)) + "/probe/v1"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return burst.ErrInvalidMeasurement
	}
	// One round trip only. Do not follow redirects or keep cookies.
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return burst.ErrInvalidMeasurement
	}
	const marker = "ok-v1"
	body, err := io.ReadAll(io.LimitReader(resp.Body, int64(len(marker)+1)))
	if err != nil {
		return err
	}
	if string(body) != marker {
		return burst.ErrInvalidMeasurement
	}
	return ctx.Err()
}

// Only positive transport evidence counts. In particular a local error,
// certificate failure or invalid response cannot prove a broken path.
func networkFailure(err error) bool {
	var cert *tls.CertificateVerificationError
	if errors.Is(err, context.Canceled) || errors.Is(err, burst.ErrInvalidMeasurement) || errors.As(err, &cert) {
		return false
	}
	for _, cause := range []error{
		context.DeadlineExceeded, io.EOF, io.ErrUnexpectedEOF, io.ErrClosedPipe,
		syscall.ECONNRESET, syscall.ECONNREFUSED, syscall.EPIPE, syscall.ETIMEDOUT,
		syscall.ENETUNREACH, syscall.EHOSTUNREACH,
	} {
		if errors.Is(err, cause) {
			return true
		}
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}
