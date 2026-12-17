//go:build failover_testtrace

package xray

import "github.com/xtls/libxray/xray/failover"

func AutoFailoverTrace() (*failover.Trace, error) {
	lockStableInstance()
	defer coreServerMu.Unlock()
	if livePolicy == nil || livePolicy.monitor == nil {
		return nil, errInstance
	}
	trace := livePolicy.monitor.Trace()
	return &trace, nil
}
