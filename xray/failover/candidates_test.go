package failover

import (
	"slices"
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

func directFirstPaths() []Path {
	return []Path{
		{Tag: "A", Exit: "a", Group: strptr("red")},
		{Tag: "B", Exit: "b", Group: strptr("blue")},
		{Tag: "C", Exit: "c", Group: strptr("green")},
		{Tag: "D", Entry: strptr("relay"), Exit: "d", Group: strptr("gold")},
	}
}

func TestSelectDirectFirst(t *testing.T) {
	t.Parallel()
	paths := directFirstPaths()
	ranked := []string{"B", "C", "D"}
	got, pair := Select(paths, nil, "A", ranked)
	require.Equal(t, []string{"B", "C", "D"}, ranked)
	require.Empty(t, pair)
	require.Equal(t, []Path{paths[1], paths[3]}, got)
}

func TestSelectRelayPriority(t *testing.T) {
	t.Parallel()
	paths := append(directFirstPaths(),
		Path{Tag: "E", Entry: strptr("i2"), Exit: "e", Group: strptr("orange")},
		Path{Tag: "shared", Entry: strptr("i3"), Exit: "f", Group: strptr("red")},
		Path{Tag: "same", Entry: strptr("i4"), Exit: "a", Group: strptr("red")},
	)
	for _, tc := range []struct {
		name, source string
		ranked, want []string
	}{
		{"relay first", "A", []string{"D", "B", "C", "E"}, []string{"D", "B"}},
		{"relay second", "A", []string{"B", "E", "D"}, []string{"B", "E"}},
		{"relay source", "D", []string{"B", "C", "E"}, []string{"B", "C"}},
		{"different group", "A", []string{"same", "shared", "B", "C", "D"}, []string{"B", "D"}},
		{"different exit", "A", []string{"same", "B", "C", "shared"}, []string{"B", "shared"}},
		{"rank within tier", "A", []string{"C", "B", "E", "D"}, []string{"C", "E"}},
		{"same exit only", "A", []string{"B", "C", "same"}, []string{"B", "same"}},
		{"unranked relays", "A", []string{"B", "A", "B", "", "foreign", "C"}, []string{"B", "C"}},
		{"one reserve", "A", []string{"B", "B", "A"}, []string{"B"}},
		{"no reserve", "A", []string{"A", "foreign"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ranked := slices.Clone(tc.ranked)
			got, _ := Select(paths, nil, tc.source, ranked)
			require.Equal(t, tc.ranked, ranked)
			var tags []string
			for _, path := range got {
				tags = append(tags, path.Tag)
			}
			require.Equal(t, tc.want, tags)
		})
	}
}

func TestSelectRelayTargets(t *testing.T) {
	t.Parallel()
	paths := append(directFirstPaths(), Path{Tag: "E", Entry: strptr("i2"), Exit: "e", Group: strptr("orange")})
	c, d := Target{Exit: "c", Group: "green"}, Target{Exit: "d", Group: "gold"}
	e := Target{Exit: "e", Group: "orange"}
	x, y := Target{Exit: "x", Group: "pink"}, Target{Exit: "y", Group: "gray"}
	for _, tc := range []struct {
		name    string
		targets []Target
		want    []Path
		pair    []Target
	}{
		{"new pair", []Target{c, d, x}, []Path{paths[1], paths[3]}, []Target{c, x}},
		{"next relay", []Target{d, x}, []Path{paths[1], paths[4]}, []Target{d, x}},
		{"no compatible relay", []Target{d, e}, paths[1:3], []Target{d, e}},
		{"single reserve fallback", []Target{c, x}, paths[1:2], []Target{c, x}},
		{"independent groups", []Target{d, x, y}, []Path{paths[1], paths[3]}, []Target{x, y}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, pair := Select(paths, tc.targets, "A", []string{"B", "C", "D", "E"})
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.pair, pair)
		})
	}
}
