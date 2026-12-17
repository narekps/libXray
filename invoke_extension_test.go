//go:build !failover_testtrace

package libXray

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAutoFailoverTraceUnavailable(t *testing.T) {
	res := invokeForTest(t, "getAutoFailoverTrace", nil)
	require.False(t, res.Success)
	require.Equal(t, "unknown method", res.Err)
	require.Equal(t, "null", string(res.Data))
}
