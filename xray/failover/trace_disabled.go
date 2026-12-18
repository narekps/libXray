//go:build !failover_testtrace

package failover

import "time"

type monitorTrace struct{}

func (*monitorTrace) admit(time.Time)                     {}
func (*monitorTrace) pin(string, Decision, time.Time)     {}
func (*episode) traceRound(int)                           {}
func (*episode) traceProbe(string, int, time.Time, error) {}

func (*monitorTrace) reset()                           {}
func (*monitorTrace) decision(string)                  {}
func (*monitorTrace) probes(int, int)                  {}
func (*monitorTrace) backoff(time.Time, time.Duration) {}
func (*monitorTrace) recovery(int, time.Time)          {}
