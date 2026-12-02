package lake

import (
	"context"
	"errors"
	"maps"
	"slices"

	identityapi "github.com/olup/porcupine/internal/identity"
)

type directIdentities struct {
	liveIdentities
	storedProfiles map[string]directReadRow
}

func (c *directCatalog) loadDirectLiveIdentities(ctx context.Context, inputs []LiveCommitInput, positions []int) (directIdentities, error) {
	state := directIdentities{}
	ids := make(map[string]struct{})
	for _, position := range positions {
		cmd := inputs[position].Identity
		if cmd == nil || cmd.Operation != identityapi.Identify && cmd.Operation != identityapi.Set {
			continue
		}
		ids[cmd.Target] = struct{}{}
		if cmd.Operation == identityapi.Identify && cmd.Anonymous != "" {
			ids[cmd.Anonymous] = struct{}{}
		}
	}
	if len(ids) == 0 {
		return state, nil
	}
	state.links = make(map[string]liveIdentityLink)
	err := c.readRows(ctx, "identity_links", []string{"anonymous_id", "identified_id", "version"}, slices.Sorted(maps.Keys(ids)), func(row directReadRow) error {
		id, _ := row.Values[0].(string)
		if _, present := ids[id]; !present {
			return nil
		}
		target, targetOK := row.Values[1].(string)
		version, versionOK := row.Values[2].(uint64)
		if _, duplicate := state.links[id]; duplicate || !targetOK || !versionOK {
			return errors.New("invalid hosted identity link")
		}
		state.links[id] = liveIdentityLink{Link: identityapi.Link{Target: target, Version: version}}
		return nil
	})
	if err != nil {
		return directIdentities{}, err
	}
	for _, position := range positions {
		cmd := inputs[position].Identity
		if cmd != nil && cmd.Operation == identityapi.Set {
			if target := state.links[cmd.Target].Target; target != "" {
				ids[target] = struct{}{}
			}
		}
	}
	state.profiles = make(map[string]liveIdentityProfile)
	state.storedProfiles = make(map[string]directReadRow)
	err = c.readRows(ctx, "identity_profiles", []string{"identified_id", "traits", "is_identified", "version"}, slices.Sorted(maps.Keys(ids)), func(row directReadRow) error {
		id, _ := row.Values[0].(string)
		if _, present := ids[id]; !present {
			return nil
		}
		traits, traitsOK := row.Values[1].(string)
		identified, identifiedOK := row.Values[2].(bool)
		version, versionOK := row.Values[3].(uint64)
		if _, duplicate := state.profiles[id]; duplicate || !traitsOK || !identifiedOK || !versionOK {
			return errors.New("invalid hosted identity profile")
		}
		state.profiles[id] = liveIdentityProfile{Profile: identityapi.Profile{Traits: []byte(traits), Identified: identified}, storedVersion: version, stored: true}
		state.storedProfiles[id] = row
		return nil
	})
	if err != nil {
		return directIdentities{}, err
	}
	return state, nil
}

func (c *directCatalog) readDirectImportVersions(ctx context.Context, ids []string) (map[string]uint64, error) {
	slices.Sort(ids)
	versions := make(map[string]uint64)
	err := c.readRows(ctx, "import_person_state", []string{"distinct_id", "profile_version"}, ids, func(row directReadRow) error {
		id, _ := row.Values[0].(string)
		if _, found := slices.BinarySearch(ids, id); !found {
			return nil
		}
		version, ok := row.Values[1].(uint64)
		if _, duplicate := versions[id]; duplicate || !ok {
			return errors.New("invalid hosted import profile version")
		}
		versions[id] = version
		return nil
	})
	return versions, err
}

func (s directIdentities) stage(ctx context.Context, catalog *directCatalog, deletions directDeletions) ([]directFile, error) {
	if err := s.resolveImportOwnership(func(ids []string) (map[string]uint64, error) {
		return catalog.readDirectImportVersions(ctx, ids)
	}); err != nil {
		return nil, err
	}
	var profiles, links [][]any
	for _, id := range slices.Sorted(maps.Keys(s.profiles)) {
		profile := s.profiles[id]
		if profile.version == 0 {
			continue
		}
		profiles = append(profiles, []any{id, uint64(profile.version), string(profile.Traits), profile.Identified})
		if previous, exists := s.storedProfiles[id]; exists {
			deletions.add(previous)
		}
	}
	for _, anonymous := range slices.Sorted(maps.Keys(s.links)) {
		link := s.links[anonymous]
		if link.created {
			links = append(links, []any{anonymous, link.Target, link.Version})
		}
	}
	var files []directFile
	for _, change := range []struct {
		table string
		rows  [][]any
	}{
		{"identity_profiles", profiles},
		{"identity_links", links},
	} {
		if len(change.rows) == 0 {
			continue
		}
		file, err := catalog.stage(ctx, change.table, change.rows)
		if err != nil {
			return nil, err
		}
		files = append(files, file)
	}
	return files, nil
}
