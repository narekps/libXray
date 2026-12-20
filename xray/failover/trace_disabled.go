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

type pairTrace struct{}

func (*Monitor) beginAttemptLocked(time.Time)                   {}
func (*Monitor) cancelAttemptLocked(*detection)                 {}
func (*Monitor) finishAttemptLocked(*detection, string, string) {}
func (*episode) traceSelection([]Target)                        {}
func (*episode) traceGet(string, error)                         {}
func (*episode) traceEvent(string, string, int, string)         {}
func (*episode) tracePair(string) *pairTrace                    { return nil }
func (*pairTrace) wait(int, chan struct{})                      {}
func (*pairTrace) start(int)                                    {}
func (*pairTrace) end(int, error)                               {}
func (*pairTrace) skip(int)                                     {}
