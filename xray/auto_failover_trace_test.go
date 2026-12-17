//go:build failover_testtrace

package xray

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xtls/libxray/xray/failover"
)

func TestUpdateAutoFailoverTimers(t *testing.T) {
	u := autoUpdate()
	u.Policy.Enabled = false
	startAuto(t, u)
	snapshot := func() failover.Trace {
		t.Helper()
		tr, err := AutoFailoverTrace()
		require.NoError(t, err)
		return *tr
	}
	autoFlow(t).Sent()
	require.Zero(t, snapshot().Pending)
	u.Policy.Enabled = true
	u.Sequence++
	require.NoError(t, UpdateAutoFailover(u))
	autoFlow(t).Sent()
	old := autoFlow(t)
	before := snapshot()
	require.Equal(t, "path-a", before.Tag)
	require.Equal(t, 1, before.Pending)
	require.NoError(t, UpdateAutoFailover(u))
	require.Equal(t, before, snapshot())
	previous := u
	u.Sequence++
	require.NoError(t, UpdateAutoFailover(u))
	require.Equal(t, before, snapshot(), "sequence-only change must preserve the active flow")
	require.Error(t, UpdateAutoFailover(previous))
	require.NoError(t, UpdateAutoFailover(u))
	require.Equal(t, before, snapshot())
	u.NetworkEpoch++
	u.Sequence++
	require.NoError(t, UpdateAutoFailover(u))
	old.Sent()
	require.Zero(t, snapshot().Pending)
	require.Greater(t, snapshot().Generation, before.Generation)
	autoFlow(t).Sent()
	require.Equal(t, 1, snapshot().Pending)
	u.Policy.Enabled = false
	u.Sequence++
	require.NoError(t, UpdateAutoFailover(u))
	require.Zero(t, snapshot().Pending)
	require.Empty(t, snapshot().Pin)
	u.Policy.Enabled = true
	u.NetworkReady = false
	u.Sequence++
	require.NoError(t, UpdateAutoFailover(u))
	autoFlow(t).Sent()
	require.Zero(t, snapshot().Pending)
	u.NetworkReady = true
	u.Sequence++
	require.NoError(t, UpdateAutoFailover(u))
	autoFlow(t).Sent()
	require.Equal(t, 1, snapshot().Pending)
	require.NoError(t, StopXray())
	_, err := AutoFailoverTrace()
	require.Error(t, err)
}
