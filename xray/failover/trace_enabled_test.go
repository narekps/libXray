//go:build failover_testtrace

package failover

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAutoFailoverDecisionTrace(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.fail("A")
		tr := f.Trace()
		require.Equal(t, "B", tr.Tag)
		require.Equal(t, "B", tr.Pin)
		require.Equal(t, "full", tr.Reason)
		require.Equal(t, time.Now().UnixMilli(), tr.DecisionUnixMs)
		require.Equal(t, uint64(1), tr.Switches)
		require.Equal(t, uint64(f.requests.Load()), tr.Probes)
		require.Zero(t, tr.Running)
		f.Update(Policy{V: 1}, true, 1)
		require.Empty(t, f.Trace().Pin)
		require.Equal(t, "A", f.Pick("A"))
	})
}
