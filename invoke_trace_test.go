//go:build failover_testtrace

package libXray

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAutoFailoverTrace(t *testing.T) {
	const config = `{
        "log":{"loglevel":"none"},
        "outbounds":[{"tag":"path","protocol":"blackhole"}],
        "routing":{"balancers":[{"tag":"auto","strategy":{"type":"leastLoad"},"selector":["path"]}]},
        "burstObservatory":{"pingConfig":{"destination":"http://127.0.0.1:1/"}}
    }`
	update := &UpdateAutoFailoverRequest{InstanceID: "sample", Sequence: 1}
	update.Policy.V = 1
	res := invokeForTest(t, "runXray", RunXrayRequest{XrayJson: config, AutoFailover: update})
	require.True(t, res.Success, res.Err)
	t.Cleanup(func() { invokeForTest(t, "stopXray", nil) })
	res = invokeForTest(t, "getAutoFailoverTrace", nil)
	require.True(t, res.Success, res.Err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(res.Data, &fields))
	require.Positive(t, fields["decisionUnixMs"])
	delete(fields, "decisionUnixMs")
	require.Equal(t, map[string]any{
		"generation": 1.0, "tag": "", "pin": "", "reason": "updated", "probes": 0.0,
		"switches": 0.0, "running": 0.0, "pending": 0.0, "peakRunning": 0.0,
		"recoverySuccesses": 0.0, "recoveryFirstUnixMs": 0.0, "recoverySecondUnixMs": 0.0,
		"backoffStartUnixMs": 0.0, "backoffMs": 0.0,
	}, fields)
}
