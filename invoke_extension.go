//go:build !failover_testtrace

package libXray

import "errors"

func invokeExtension(_ LibXrayInvokeRequest) string {
	return encodeInvokeResponse(nil, errors.New("unknown method"))
}
