//go:build !failover_testtrace

package failover

import (
	"reflect"
	"testing"
)

func TestNoMonitorTrace(t *testing.T) {
	t.Parallel()
	if _, ok := reflect.TypeFor[monitorTrace]().FieldByName("AttemptHistory"); ok {
		t.Fatal("release monitor unexpectedly stores attempt history")
	}
	if reflect.TypeFor[monitorTrace]().Size() != 0 {
		t.Fatal("release monitor must not store diagnostics")
	}
	if _, ok := reflect.TypeFor[*Monitor]().MethodByName("Trace"); ok {
		t.Fatal("release monitor unexpectedly exports Trace")
	}
}
