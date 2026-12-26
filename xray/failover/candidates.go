package failover

// Select returns up to two ranked reserves and a single pair for the entire
// episode. The caller removes quarantined tags from the live ranking.
func Select(paths []Path, targets []Target, source string, ranked []string) ([]Path, []Target) {
	byTag := make(map[string]Path, len(paths))
	for _, p := range paths {
		byTag[p.Tag] = p
	}
	origin, ok := byTag[source]
	if !ok || source == "" {
		return nil, nil
	}
	delete(byTag, source)
	var levels [3][]Path
	for _, tag := range ranked {
		p, ok := byTag[tag]
		if !ok || tag == "" {
			continue
		}
		delete(byTag, tag)
		sameEntry := entry(origin) == entry(p)
		switch {
		case p.Exit != origin.Exit:
			level := 1
			if (!sameEntry || p.Entry == nil) && origin.Group != nil && p.Group != nil &&
				*origin.Group != "" && *p.Group != "" && *origin.Group != *p.Group {
				level = 0
			}
			levels[level] = append(levels[level], p)
		case !sameEntry:
			levels[2] = append(levels[2], p)
		}
	}
	var reserves []Path
	for _, level := range levels {
		reserves = append(reserves, level[:min(2-len(reserves), len(level))]...)
	}
	if len(reserves) == 0 || reserves[0].Exit == origin.Exit {
		return reserves, nil
	}
	pair := targetPair(targets, origin, reserves)
	if len(pair) == 0 && len(reserves) == 2 {
		if fallback := targetPair(targets, origin, reserves[:1]); len(fallback) == 2 {
			return reserves[:1], fallback
		}
	}
	if origin.Entry != nil || len(reserves) != 2 || reserves[0].Entry != nil || reserves[1].Entry != nil {
		return reserves, pair
	}

	// Two direct reserves can fail together with the source. Keep the
	// first choice and try relays in the same tiers and ranking order,
	// without sacrificing an available pair for partial verification.
	for _, level := range levels {
		for _, relay := range level {
			if relay.Entry == nil {
				continue
			}
			candidate := []Path{reserves[0], relay}
			if next := targetPair(targets, origin, candidate); len(next) >= len(pair) {
				return candidate, next
			}
		}
	}
	return reserves, pair
}

func entry(p Path) string {
	if p.Entry == nil {
		return ""
	}
	return *p.Entry
}

func targetPair(targets []Target, origin Path, reserves []Path) []Target {
	exits, groups := map[string]bool{}, map[string]bool{}
	for _, p := range append([]Path{origin}, reserves...) {
		exits[p.Exit] = true
		if p.Group != nil {
			groups[*p.Group] = true
		}
	}
	var pair []Target
	// Pick independent groups first, preserving policy order within each tier.
	for _, shared := range []bool{false, true} {
		for _, t := range targets {
			if t.Exit == "" || t.Group == "" || exits[t.Exit] || groups[t.Group] != shared {
				continue
			}
			if len(pair) > 0 && (t.Group == pair[0].Group || t.Exit == pair[0].Exit) {
				continue
			}
			pair = append(pair, t)
			if len(pair) == 2 {
				return pair
			}
		}
	}
	return nil
}
