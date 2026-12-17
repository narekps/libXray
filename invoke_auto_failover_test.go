package libXray

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUpdateAutoFailover(t *testing.T) {
	const config = `{"log":{"loglevel":"none"},"outbounds":[{"protocol":"freedom","tag":"direct"}]}`
	run := func(id string) {
		t.Helper()
		payload := map[string]any{"xrayJson": config}
		if id != "" {
			payload["autoFailover"] = map[string]any{"instanceId": id, "sequence": 1, "policy": map[string]any{"enabled": false, "v": 1}, "networkReady": true, "networkEpoch": 1}
		}
		res := invokeForTest(t, "runXray", payload)
		require.True(t, res.Success, res.Err)
		if id == "" {
			requireNoDataObject(t, res)
		} else {
			require.JSONEq(t, `{"instanceId":"`+id+`","sequence":1}`, string(res.Data))
		}
	}
	stop := func() {
		t.Helper()
		res := invokeForTest(t, "stopXray", nil)
		require.True(t, res.Success, res.Err)
		requireNoDataObject(t, res)
	}
	t.Cleanup(stop)
	update := func(id string, seq int, ready, ok bool) {
		t.Helper()
		res := invokeForTest(t, "updateAutoFailover", map[string]any{"instanceId": id, "sequence": seq, "policy": map[string]any{"enabled": false, "v": 1}, "networkReady": ready, "networkEpoch": 1})
		require.Equal(t, ok, res.Success, res.Err)
		if ok {
			ack, err := json.Marshal(map[string]any{"instanceId": id, "sequence": seq})
			require.NoError(t, err)
			require.JSONEq(t, string(ack), string(res.Data))
		} else {
			require.NotEmpty(t, res.Err)
			require.Equal(t, "null", string(res.Data))
		}
	}

	run("")
	update("first", 1, true, false)
	stop()
	run("first")
	update("first", 1, true, true)
	update("first", 2, false, true)
	update("first", 2, false, true)
	update("first", 2, true, false)
	update("first", 1, true, false)
	stop()
	update("first", 3, true, false)
	run("second")
	update("first", 3, true, false)
	update("second", 2, true, true)
	update("second", 1, true, false)
	update("second", 2, true, true)
	for method, payload := range map[LibXrayMethod]any{
		"testXray":  TestXrayRequest{XrayJson: config},
		"pingBatch": PingBatchRequest{Configs: []PingBatchItemRequest{{XrayJson: config}}, Timeout: 1, URL: "http://127.0.0.1:1/"},
	} {
		res := invokeForTest(t, method, payload)
		require.False(t, res.Success)
		require.Contains(t, res.Err, "isolated process")
	}
	stop()
	require.True(t, invokeForTest(t, "testXray", TestXrayRequest{XrayJson: config}).Success)
	update("second", 3, true, false)
}

func TestAutoFailoverModels(t *testing.T) {
	const body = `{"instanceId":"test","sequence":7,"policy":{"v":1,"enabled":true,"paths":[{"tag":"a","entry":null,"exit":"e","group":null}]},"networkReady":false,"networkEpoch":2}`
	var update UpdateAutoFailoverRequest
	require.NoError(t, json.Unmarshal([]byte(body), &update))
	raw, err := json.Marshal(RunXrayRequest{XrayJson: "{}", AutoFailover: &update})
	require.NoError(t, err)
	require.JSONEq(t, `{"xrayJson":"{}","autoFailover":`+body+`}`, string(raw))
	raw, err = json.Marshal(RunXrayRequest{XrayJson: "{}"})
	require.NoError(t, err)
	require.JSONEq(t, `{"xrayJson":"{}"}`, string(raw))
	for _, bad := range []string{`{"instanceId":"test","sequence":-1}`, `{"instanceId":"test","networkEpoch":1.25}`, `{"sequence":18446744073709551616}`} {
		res := invokeForTest(t, "updateAutoFailover", json.RawMessage(bad))
		require.False(t, res.Success)
		require.Equal(t, "null", string(res.Data))
	}
}
