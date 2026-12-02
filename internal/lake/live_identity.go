package lake

import (
	"bytes"
	"context"
	"database/sql"
	"maps"
	"slices"
	"strconv"

	identityapi "github.com/olup/porcupine/internal/identity"
	"github.com/olup/porcupine/internal/ingest"
)

type liveIdentityProfile struct {
	identityapi.Profile
	version              int64
	storedVersion        uint64
	stored               bool
	checkImportOwnership bool
}

type liveIdentityLink struct {
	identityapi.Link
	created bool
}

type liveIdentities struct {
	profiles map[string]liveIdentityProfile
	links    map[string]liveIdentityLink
}

func loadLiveIdentities(ctx context.Context, tx *sql.Tx, inputs []LiveCommitInput, positions []int) (liveIdentities, error) {
	var state liveIdentities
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

	var err error
	state.links, err = readLiveIdentityLinks(ctx, tx, slices.Collect(maps.Keys(ids)))
	if err != nil {
		return liveIdentities{}, err
	}
	// A set may follow a stored link to a profile outside the input IDs.
	// Targets of links created within this batch are already in ids.
	for _, position := range positions {
		cmd := inputs[position].Identity
		if cmd != nil && cmd.Operation == identityapi.Set {
			if target := state.links[cmd.Target].Target; target != "" {
				ids[target] = struct{}{}
			}
		}
	}
	state.profiles, err = readLiveIdentityProfiles(ctx, tx, slices.Collect(maps.Keys(ids)))
	return state, err
}

func readLiveIdentityLinks(ctx context.Context, tx *sql.Tx, ids []string) (map[string]liveIdentityLink, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT l.anonymous_id,l.identified_id,l.version FROM lake.identity_links AS l
		SEMI JOIN UNNEST(CAST(? AS VARCHAR[])) AS batch(id) ON l.anonymous_id=batch.id
	`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	links := make(map[string]liveIdentityLink)
	for rows.Next() {
		var id string
		var link liveIdentityLink
		if err := rows.Scan(&id, &link.Target, &link.Version); err != nil {
			return nil, err
		}
		links[id] = link
	}
	return links, rows.Err()
}

func readLiveIdentityProfiles(ctx context.Context, tx *sql.Tx, ids []string) (map[string]liveIdentityProfile, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT p.identified_id,p.traits,p.is_identified,p.version FROM lake.identity_profiles AS p
		SEMI JOIN UNNEST(CAST(? AS VARCHAR[])) AS batch(id) ON p.identified_id=batch.id
	`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	profiles := make(map[string]liveIdentityProfile)
	for rows.Next() {
		var id, traits string
		profile := liveIdentityProfile{stored: true}
		if err := rows.Scan(&id, &traits, &profile.Identified, &profile.storedVersion); err != nil {
			return nil, err
		}
		profile.Traits = []byte(traits)
		profiles[id] = profile
	}
	return profiles, rows.Err()
}

func (s liveIdentities) Profile(_ context.Context, id string) (identityapi.Profile, error) {
	return s.profiles[id].Profile, nil
}

func (s liveIdentities) Link(_ context.Context, id string) (identityapi.Link, error) {
	return s.links[id].Link, nil
}

func (s liveIdentities) apply(ctx context.Context, eventID int64, cmd identityapi.Command) (string, error) {
	decision, err := identityapi.Evaluate(ctx, cmd, s)
	if err != nil {
		return "", err
	}
	snapshot := emptyLiveIdentitySnapshot(strconv.FormatInt(eventID, 10))
	if !decision.Ignored {
		profile := s.profiles[decision.Target]
		if profile.Identified != decision.Identified || !bytes.Equal(profile.Traits, decision.Traits) {
			profile.Profile = identityapi.Profile{Traits: decision.Traits, Identified: decision.Identified}
			profile.version = eventID
			profile.checkImportOwnership = false
			s.profiles[decision.Target] = profile
		} else if !profile.Identified && profile.version == 0 {
			// A live $set takes ownership of an archived profile even with identical traits.
			profile.version = eventID
			profile.checkImportOwnership = true
			s.profiles[decision.Target] = profile
		}
		snapshot.IdentifiedID, snapshot.Identified = decision.Target, decision.Identified
		if err := ingest.DecodeJSON(decision.Traits, &snapshot.Traits); err != nil {
			return "", err
		}
		if link := decision.Link; link != nil {
			version := link.Version
			if link.Create {
				version = uint64(eventID)
				s.links[link.Anonymous] = liveIdentityLink{Link: identityapi.Link{Target: link.Target, Version: version}, created: true}
			}
			snapshot.Links = append(snapshot.Links, IdentityLinkSnapshot{AnonymousID: link.Anonymous, IdentifiedID: link.Target, Version: strconv.FormatUint(version, 10)})
		}
	}
	return encodeNativeLiveSnapshot(snapshot)
}

func (s liveIdentities) resolveImportOwnership(load func([]string) (map[string]uint64, error)) error {
	var ids []string
	for id, profile := range s.profiles {
		if profile.checkImportOwnership {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	versions, err := load(ids)
	if err != nil {
		return err
	}
	for _, id := range ids {
		profile := s.profiles[id]
		if version, found := versions[id]; !found || version != profile.storedVersion {
			profile.version = 0
		}
		profile.checkImportOwnership = false
		s.profiles[id] = profile
	}
	return nil
}

func readLiveImportVersions(ctx context.Context, tx *sql.Tx, ids []string) (map[string]uint64, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT p.distinct_id,p.profile_version FROM lake.import_person_state AS p
		SEMI JOIN UNNEST(CAST(? AS VARCHAR[])) AS batch(id) ON p.distinct_id=batch.id
	`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	versions := make(map[string]uint64)
	for rows.Next() {
		var id string
		var version uint64
		if err := rows.Scan(&id, &version); err != nil {
			return nil, err
		}
		versions[id] = version
	}
	return versions, rows.Err()
}

func (s liveIdentities) write(ctx context.Context, tx *sql.Tx) error {
	if err := s.resolveImportOwnership(func(ids []string) (map[string]uint64, error) {
		return readLiveImportVersions(ctx, tx, ids)
	}); err != nil {
		return err
	}
	var ids, traits, replaced []string
	var versions []int64
	var identified []bool
	for id, profile := range s.profiles {
		if profile.version == 0 {
			continue
		}
		ids = append(ids, id)
		traits = append(traits, string(profile.Traits))
		versions = append(versions, profile.version)
		identified = append(identified, profile.Identified)
		if profile.stored {
			replaced = append(replaced, id)
		}
	}
	if len(replaced) > 0 {
		if _, err := tx.ExecContext(ctx, `DELETE FROM lake.identity_profiles WHERE identified_id IN (SELECT unnest(CAST(? AS VARCHAR[])))`, replaced); err != nil {
			return err
		}
	}
	if len(ids) > 0 {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO lake.identity_profiles (identified_id,version,traits,is_identified)
			SELECT unnest(CAST(? AS VARCHAR[])),unnest(CAST(? AS BIGINT[])),
			       unnest(CAST(? AS VARCHAR[])),unnest(CAST(? AS BOOLEAN[]))
		`, ids, versions, traits, identified); err != nil {
			return err
		}
	}

	var anonymous, targets []string
	var linkVersions []uint64
	for id, link := range s.links {
		if link.created {
			anonymous = append(anonymous, id)
			targets = append(targets, link.Target)
			linkVersions = append(linkVersions, link.Version)
		}
	}
	if len(anonymous) == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO lake.identity_links (anonymous_id,identified_id,version)
		SELECT unnest(CAST(? AS VARCHAR[])),unnest(CAST(? AS VARCHAR[])),unnest(CAST(? AS UBIGINT[]))
	`, anonymous, targets, linkVersions)
	return err
}
