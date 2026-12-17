package failover

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/app/observatory/burst"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
)

func TestPinnedProbe(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		status   int
		body     string
		rejected bool
	}{
		{"ok", 200, "ok-v1", false}, {"redirect", 302, "ok-v1", false}, {"busy", 429, "ok-v1", false},
		{"suffix", 200, "ok-v1\n", false}, {"empty", 200, "", false}, {"bad pin", 200, "ok-v1", true},
		{"expired", 200, "ok-v1", true}, {"not yet valid", 200, "ok-v1", true}, {"different signer", 200, "ok-v1", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var requests atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.Method != "GET" || r.RequestURI != "/probe/v1" || r.Header.Get("Cookie") != "" || r.TLS.Version < tls.VersionTLS12 {
					t.Error("unexpected probe request")
				}
				w.Header().Set("Location", "/probe/v1")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			server.Config.ErrorLog = log.New(io.Discard, "", 0)
			key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
			require.NoError(t, err)
			cert := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
			signer := key
			parent := cert
			switch tc.name {
			case "expired":
				cert.NotAfter = time.Now().Add(-time.Minute)
			case "not yet valid":
				cert.NotBefore = time.Now().Add(time.Minute)
			case "different signer":
				signer, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
				require.NoError(t, err)
				// Identical issuer name with a different signing key.
				parent = &x509.Certificate{Subject: cert.Subject, PublicKey: &signer.PublicKey}
			}
			der, err := x509.CreateCertificate(rand.Reader, cert, parent, &key.PublicKey, signer)
			require.NoError(t, err)
			server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
			server.StartTLS()
			defer server.Close()
			hash := sha256.Sum256(server.Certificate().RawSubjectPublicKeyInfo)
			if tc.name == "bad pin" {
				hash[0] ^= 1
			}
			target := Target{IP: "192.0.2.17", Port: 8443, SPKI: base64.StdEncoding.EncodeToString(hash[:])}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			err = probeTarget(ctx, "B", target, func(ctx context.Context, dest xnet.Destination) (net.Conn, error) {
				if session.GetForcedOutboundTagFromContext(ctx) != "B" || !session.ContentFromContext(ctx).SkipDNSResolve || dest.Address.String() != target.IP || int(dest.Port) != target.Port || dest.Network != xnet.Network_TCP {
					t.Error("wrong path or destination")
				}
				return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
			})
			if tc.name == "ok" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, burst.ErrInvalidMeasurement)
				require.False(t, networkFailure(err))
			}
			if tc.rejected {
				require.Zero(t, requests.Load())
			} else {
				require.Equal(t, int32(1), requests.Load())
			}
		})
	}
}
