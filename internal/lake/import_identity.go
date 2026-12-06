package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"

	"github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/identity"
	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/ingest"
)

// Native limits are independent of source block framing. The byte ceiling
// permits the measured 8/16/32 MiB policies; the job freezes its smaller policy.
const (
	MaxNativeImportBatchBytes          = 32 << 20
	MaxNativeImportBatchRows           = 8192
	maxNativeImportIdentityRows        = 1024
	maxNativeImportIdentityIDs         = 2048
	maxNativeImportRetainedBytes int64 = 128 << 20
)

var ErrImportBatchCapacity = errors.New("native import historical state exceeds retained budget")

type nativeImportBounds struct {
	bytes                           int64
	rows, identityRows, identityIDs int
	retained                        int64
}

func importBounds(version int) nativeImportBounds {
	if version == 3 {
		p := importer.HostedBatchPolicy()
		return nativeImportBounds{importer.MaxWindowDecodedBytes, importer.MaxWindowRows, p.MaxIdentityRows, p.MaxIdentityIDs, p.MaxRetainedBytes}
	}
	if version == 2 {
		p := importer.HostedBatchPolicy()
		return nativeImportBounds{p.MaxDecodedBytes, p.MaxRows, p.MaxIdentityRows, p.MaxIdentityIDs, p.MaxRetainedBytes}
	}
	return nativeImportBounds{MaxNativeImportBatchBytes, MaxNativeImportBatchRows, maxNativeImportIdentityRows, maxNativeImportIdentityIDs, maxNativeImportRetainedBytes}
}

const MaxNativeImportPeriodRows = 100_000

func historicalBatchInputs(candidates []ImportCandidate) ([]string, int64, error) {
	return historicalBatchInputsBounded(candidates, importBounds(0))
}

func historicalBatchInputsBounded(candidates []ImportCandidate, bounds nativeImportBounds) ([]string, int64, error) {
	ids := map[string]bool{}
	var retained int64
	identityRows := 0
	for _, c := range candidates {
		// Includes detached canonical/projection copies and per-row bookkeeping.
		e, p := c.Row.Event, c.Row.Person
		retained += 1024 + 4*int64(len(e.ProjectID)+len(e.UUID)+len(e.Event)+len(e.DistinctID)+len(e.Properties)+len(e.Context)+len(e.SourceID)+len(e.MessageID)+len(e.Timestamp)+len(e.ReceivedAt)+len(e.EventType)+len(p.InternalID)+len(p.IdentifiedID)+len(p.Properties))
		for _, id := range p.DistinctIDs {
			retained += 32 + 4*int64(len(id))
		}
		if metadata := c.Row.Ingestion; metadata != nil {
			retained += 128 + 4*int64(len(metadata.MessageID)+len(metadata.EventType)+len(metadata.Context)+len(metadata.Protocol))
		}
		if retained > bounds.retained {
			return nil, 0, ErrImportBatchCapacity
		}
		target, anonymous := importer.HistoricalStateIDs(c.Row)
		if target != "" {
			ids[target] = true
			identityRows++
		}
		if anonymous != "" {
			ids[anonymous] = true
		}
		if identityRows > bounds.identityRows || len(ids) > bounds.identityIDs || retained > bounds.retained {
			return nil, 0, ErrImportBatchCapacity
		}
	}
	keys := make([]string, 0, len(ids))
	for id := range ids {
		keys = append(keys, id)
	}
	sort.Strings(keys)
	return keys, retained, nil
}

type historicalBatchState struct {
	values                            map[string]importer.HistoricalIdentityState
	profiles, links, persons          map[string]bool
	existingProfiles, existingPersons map[string]bool
	retained, limit                   int64
}

func (s *historicalBatchState) retain(n int64) error {
	if n < 0 || n > s.limit-s.retained {
		return ErrImportBatchCapacity
	}
	s.retained += n
	return nil
}

func loadHistoricalBatchState(ctx context.Context, tx *sql.Tx, ids []string) (*historicalBatchState, error) {
	return loadHistoricalBatchStateRetained(ctx, tx, ids, 0, importBounds(0))
}

func loadHistoricalBatchStateRetained(ctx context.Context, tx *sql.Tx, ids []string, retained int64, bounds nativeImportBounds) (*historicalBatchState, error) {
	s := &historicalBatchState{values: map[string]importer.HistoricalIdentityState{}, profiles: map[string]bool{}, links: map[string]bool{}, persons: map[string]bool{}, existingProfiles: map[string]bool{}, existingPersons: map[string]bool{}, limit: bounds.retained}
	if err := s.retain(retained); err != nil {
		return nil, err
	}
	if len(ids) > bounds.identityIDs {
		return nil, ErrImportBatchCapacity
	}
	for _, id := range ids {
		if !identity.ValidID(id) {
			return nil, errors.New("invalid native historical identity ID")
		}
		s.values[id] = importer.HistoricalIdentityState{}
	}
	if len(ids) == 0 {
		return s, nil
	}
	// Check aggregate stored size before materializing any traits or malformed
	// oversized metadata. A live profile can grow beyond one imported row.
	var size int64
	err := tx.QueryRowContext(ctx, `SELECT coalesce(sum(n),0) FROM (
 SELECT octet_length(encode(traits)) AS n FROM lake.identity_profiles WHERE identified_id IN (SELECT unnest(CAST(? AS VARCHAR[])))
 UNION ALL SELECT octet_length(encode(person_id))+octet_length(encode(source_id)) FROM lake.import_person_state WHERE distinct_id IN (SELECT unnest(CAST(? AS VARCHAR[])))
 UNION ALL SELECT octet_length(encode(identified_id)) FROM lake.identity_links WHERE anonymous_id IN (SELECT unnest(CAST(? AS VARCHAR[]))))`, ids, ids, ids).Scan(&size)
	if err != nil {
		return nil, err
	}
	if size > bounds.retained/8 {
		return nil, ErrImportBatchCapacity
	}
	if err = s.retain(8*size + int64(len(ids))*1024); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT distinct_id,person_id,person_version,mapping_version,profile_version,deleted,source_id FROM lake.import_person_state WHERE distinct_id IN (SELECT unnest(CAST(? AS VARCHAR[])))`, ids)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var id string
		var p importer.HistoricalPersonState
		if err = rows.Scan(&id, &p.PersonID, &p.PersonVersion, &p.MappingVersion, &p.ProfileVersion, &p.Deleted, &p.SourceID); err != nil {
			rows.Close()
			return nil, err
		}
		v := s.values[id]
		if v.Person.Found || p.PersonID == "" || len(p.PersonID) > 1000 || p.SourceID == "" || len(p.SourceID) > 200 {
			rows.Close()
			return nil, errors.New("invalid stored historical person state")
		}
		p.Found = true
		s.existingPersons[id] = true
		v.Person = p
		s.values[id] = v
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	rows, err = tx.QueryContext(ctx, `SELECT identified_id,version,traits,is_identified FROM lake.identity_profiles WHERE identified_id IN (SELECT unnest(CAST(? AS VARCHAR[])))`, ids)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var id, traits string
		var version uint64
		var identified bool
		if err = rows.Scan(&id, &version, &traits, &identified); err != nil {
			rows.Close()
			return nil, err
		}
		v := s.values[id]
		var object map[string]any
		if v.ProfileFound || version == 0 || ingest.DecodeJSON([]byte(traits), &object) != nil || object == nil {
			rows.Close()
			return nil, errors.New("invalid stored historical profile")
		}
		v.ProfileFound = true
		s.existingProfiles[id] = true
		v.ProfileVersion = version
		v.Profile = identity.Profile{Traits: json.RawMessage(traits), Identified: identified}
		s.values[id] = v
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	rows, err = tx.QueryContext(ctx, `SELECT anonymous_id,identified_id,version FROM lake.identity_links WHERE anonymous_id IN (SELECT unnest(CAST(? AS VARCHAR[])))`, ids)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var id string
		var link identity.Link
		if err = rows.Scan(&id, &link.Target, &link.Version); err != nil {
			rows.Close()
			return nil, err
		}
		v := s.values[id]
		if v.Link.Target != "" || !identity.ValidID(link.Target) || link.Version == 0 {
			rows.Close()
			return nil, errors.New("invalid stored historical link")
		}
		v.Link = link
		s.values[id] = v
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *historicalBatchState) State(target, anonymous string) importer.HistoricalState {
	state := importer.HistoricalState{Target: s.values[target]}
	if anonymous != "" && anonymous != target {
		state.Anonymous = s.values[anonymous]
	}
	return state
}

func (s *historicalBatchState) savePerson(target string, person importer.HistoricalPersonState, version uint64) error {
	v, ok := s.values[target]
	if !ok {
		return errors.New("historical person outside loaded batch")
	}
	if err := s.retain(int64(len(person.PersonID)+len(person.SourceID)) + 128); err != nil {
		return err
	}
	person.Found = true
	person.ProfileVersion = version
	v.Person = person
	s.values[target] = v
	s.persons[target] = true
	return nil
}

func (s *historicalBatchState) Apply(e event.Event, d importer.HistoricalDecision) (event.Event, error) {
	if !d.Control {
		return e, nil
	}
	snapshot := emptyLiveIdentitySnapshot(strconv.FormatInt(e.ID, 10))
	if profile := d.Profile; profile != nil {
		v, ok := s.values[profile.Target]
		if !ok {
			return e, errors.New("historical profile outside loaded batch")
		}
		if err := s.retain(8*int64(len(profile.Traits)) + 512); err != nil {
			return e, err
		}
		v.ProfileFound = true
		v.ProfileVersion = uint64(e.ID)
		v.Profile = identity.Profile{Traits: append(json.RawMessage(nil), profile.Traits...), Identified: profile.Identified}
		s.values[profile.Target] = v
		s.profiles[profile.Target] = true
		snapshot.IdentifiedID, snapshot.Identified = profile.Target, profile.Identified
		if err := ingest.DecodeJSON(profile.Traits, &snapshot.Traits); err != nil {
			return e, err
		}
		if link := profile.Link; link != nil {
			version := link.Version
			if link.Create {
				version = uint64(e.ID)
				a, ok := s.values[link.Anonymous]
				if !ok || a.Link.Target != "" {
					return e, errors.New("historical link outside loaded batch or already present")
				}
				a.Link = identity.Link{Target: link.Target, Version: version}
				s.values[link.Anonymous] = a
				s.links[link.Anonymous] = true
			}
			snapshot.Links = append(snapshot.Links, IdentityLinkSnapshot{AnonymousID: link.Anonymous, IdentifiedID: link.Target, Version: strconv.FormatUint(version, 10)})
		}
	}
	if d.Person != nil {
		if err := s.savePerson(snapshot.IdentifiedID, *d.Person, uint64(e.ID)); err != nil {
			return e, err
		}
	}
	// Freeze now: later rows may replace the same profile or link.
	var err error
	e.IdentitySnapshot, err = encodeNativeLiveSnapshot(snapshot)
	if err == nil {
		err = s.retain(2 * int64(len(e.IdentitySnapshot)))
	}
	return e, err
}

func (s *historicalBatchState) Write(ctx context.Context, tx *sql.Tx) error {
	keys := func(dirty map[string]bool) []string {
		ids := make([]string, 0, len(dirty))
		for id := range dirty {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		return ids
	}
	ids := keys(s.profiles)
	if len(ids) > 0 {
		traits := make([]string, len(ids))
		versions := make([]uint64, len(ids))
		identified := make([]bool, len(ids))
		for i, id := range ids {
			v := s.values[id]
			traits[i] = string(v.Profile.Traits)
			versions[i] = v.ProfileVersion
			identified[i] = v.Profile.Identified
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM lake.identity_profiles WHERE identified_id IN (SELECT unnest(CAST(? AS VARCHAR[])))`, ids); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO lake.identity_profiles (identified_id,version,traits,is_identified) SELECT unnest(CAST(? AS VARCHAR[])),unnest(CAST(? AS UBIGINT[])),unnest(CAST(? AS VARCHAR[])),unnest(CAST(? AS BOOLEAN[]))`, ids, versions, traits, identified); err != nil {
			return err
		}
	}
	ids = keys(s.links)
	if len(ids) > 0 {
		targets := make([]string, len(ids))
		versions := make([]uint64, len(ids))
		for i, id := range ids {
			v := s.values[id].Link
			targets[i] = v.Target
			versions[i] = v.Version
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO lake.identity_links (anonymous_id,identified_id,version) SELECT unnest(CAST(? AS VARCHAR[])),unnest(CAST(? AS VARCHAR[])),unnest(CAST(? AS UBIGINT[]))`, ids, targets, versions); err != nil {
			return err
		}
	}
	ids = keys(s.persons)
	if len(ids) > 0 {
		persons := make([]string, len(ids))
		sources := make([]string, len(ids))
		pv := make([]string, len(ids))
		mv := make([]string, len(ids))
		versions := make([]uint64, len(ids))
		deleted := make([]bool, len(ids))
		for i, id := range ids {
			p := s.values[id].Person
			persons[i] = p.PersonID
			sources[i] = p.SourceID
			pv[i] = strconv.FormatUint(p.PersonVersion, 10)
			mv[i] = strconv.FormatUint(p.MappingVersion, 10)
			versions[i] = p.ProfileVersion
			deleted[i] = p.Deleted
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM lake.import_person_state WHERE distinct_id IN (SELECT unnest(CAST(? AS VARCHAR[])))`, ids); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO lake.import_person_state (distinct_id,person_id,person_version,mapping_version,profile_version,deleted,source_id) SELECT unnest(CAST(? AS VARCHAR[])),unnest(CAST(? AS VARCHAR[])),CAST(unnest(CAST(? AS VARCHAR[])) AS UBIGINT),CAST(unnest(CAST(? AS VARCHAR[])) AS UBIGINT),unnest(CAST(? AS UBIGINT[])),unnest(CAST(? AS BOOLEAN[])),unnest(CAST(? AS VARCHAR[]))`, ids, persons, pv, mv, versions, deleted, sources); err != nil {
			return fmt.Errorf("write historical person state: %w", err)
		}
	}
	return nil
}
