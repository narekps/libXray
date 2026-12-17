//go:build !failover_testtrace

package failover

type monitorTrace struct{}

func (*monitorTrace) reset()          {}
func (*monitorTrace) decision(string) {}
func (*monitorTrace) probes(int)      {}
