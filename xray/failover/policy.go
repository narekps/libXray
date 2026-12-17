// Package failover observes the first response on balanced outbound paths.
package failover

// Policy describes the paths and optional independent verification targets.
type Policy struct {
	V       int      `json:"v"`
	Enabled bool     `json:"enabled"`
	Paths   []Path   `json:"paths,omitempty"`
	Targets []Target `json:"targets,omitempty"`
}

// Path identifies an outbound and its topology. A direct path has no entry.
type Path struct {
	Tag   string  `json:"tag"`
	Entry *string `json:"entry"`
	Exit  string  `json:"exit"`
	Group *string `json:"group"`
}

// Target identifies a pinned verification service on an exit.
type Target struct {
	Exit  string `json:"exit"`
	Group string `json:"group"`
	IP    string `json:"ip"`
	Port  int    `json:"port"`
	SPKI  string `json:"spki"`
}
