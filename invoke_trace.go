//go:build failover_testtrace

package libXray

import (
	"errors"

	"github.com/xtls/libxray/xray"
)

func invokeExtension(request LibXrayInvokeRequest) string {
	if request.Method == "getAutoFailoverTrace" {
		return encodeInvokeResponse(xray.AutoFailoverTrace())
	}
	return encodeInvokeResponse(nil, errors.New("unknown method"))
}
