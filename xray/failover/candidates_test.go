package failover

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func strptr(s string) *string { return &s }

func TestSelectPaths(t *testing.T) {
	t.Parallel()
	paths := []Path{
		{Tag: "A", Entry: strptr("i1"), Exit: "a", Group: strptr("red")},
		{Tag: "same", Entry: strptr("i2"), Exit: "a", Group: strptr("red")},
		{Tag: "shared", Entry: strptr("i1"), Exit: "b", Group: strptr("blue")},
		{Tag: "unknown", Exit: "c"},
		{Tag: "B", Exit: "b", Group: strptr("blue")},
		{Tag: "C", Entry: strptr("i3"), Exit: "c", Group: strptr("green")},
		{Tag: "dup", Entry: strptr("i1"), Exit: "a", Group: strptr("red")},
	}
	for _, tc := range []struct{ ranked, want []string }{
		{[]string{"foreign", "A", "same", "shared", "unknown", "C", "C", "B"}, []string{"C", "B"}},
		{[]string{"same", "shared", "unknown"}, []string{"shared", "unknown"}},
		{[]string{"dup", "same"}, []string{"same"}},
		{[]string{"same", "unknown"}, []string{"unknown", "same"}},
	} {
		got, pair := Select(paths, nil, "A", tc.ranked)
		var tags []string
		for _, path := range got {
			tags = append(tags, path.Tag)
		}
		require.Equal(t, tc.want, tags)
		require.Empty(t, pair)
	}
	got, _ := Select(paths, nil, "missing", []string{"B", "C"})
	require.Empty(t, got)
}

func TestSelectTargets(t *testing.T) {
	t.Parallel()
	paths := []Path{{Tag: "A", Exit: "a", Group: strptr("red")}, {Tag: "B", Exit: "b", Group: strptr("blue")}, {Tag: "C", Exit: "c", Group: strptr("green")}}
	targets := []Target{
		{Exit: "a", Group: "red"}, {Exit: "b", Group: "blue"}, {Exit: "c", Group: "green"},
		{Exit: "d", Group: ""}, {Exit: "e", Group: "red"}, {Exit: "f", Group: "blue"},
		{Exit: "g", Group: "gold"}, {Exit: "h", Group: "gold"}, {Exit: "i", Group: "pink"},
	}
	ranked := []string{"B", "C"}
	for _, tc := range []struct {
		targets []Target
		n       int
		pair    []Target
	}{
		{targets, 2, []Target{targets[6], targets[8]}},
		{targets[:6], 2, targets[4:6]},
		{targets[:5], 1, []Target{targets[2], targets[4]}},
		{targets[:4], 2, nil},
		{targets[6:8], 2, nil},
	} {
		got, pair := Select(paths, tc.targets, "A", ranked)
		require.Equal(t, paths[1:tc.n+1], got)
		require.Equal(t, tc.pair, pair)
	}
}
