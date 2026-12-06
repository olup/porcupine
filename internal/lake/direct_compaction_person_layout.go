package lake

import (
	"context"
	"fmt"
	"slices"
)

const (
	directPersonMarker                 = "-person-v1-"
	directPersonBucketMarker           = "-person-bucket-v1-"
	directPersonFullMarker             = "-person-full-v1-"
	directPersonBucketFullMarker       = "-person-bucket-full-v1-"
	directPersonBucketWidth      int64 = 16_384
)

var directPersonColumn = directColumn{id: directTypedPropertyIDBase + directTypedPropertyLimit + 1, name: "person_idx", kind: "int64", nullable: true}
var directPersonBucketColumn = directColumn{id: directTypedPropertyIDBase + directTypedPropertyLimit + 2, name: "person_bucket", kind: "int64", nullable: true}

func directCompactionPersonVersion(path string) (int64, bool) {
	layout := parseDirectCompactionFilename(path)
	return layout.personVersion, layout.persons
}

func directCompactionPersonBucketed(path string) bool {
	return parseDirectCompactionFilename(path).bucketed
}

func directCompactionPersonComplete(path string) bool {
	return parseDirectCompactionFilename(path).complete
}

func (c *directCatalog) personBucketed(tier int) bool {
	return c.compactionPersons != nil && c.compactionPersonBuckets && tier >= 2
}

func (c *directCatalog) personMarker(tier int, complete bool) string {
	if c.compactionPersons == nil {
		return ""
	}
	marker := directPersonMarker
	if complete {
		marker = directPersonFullMarker
	}
	if c.personBucketed(tier) {
		marker = directPersonBucketMarker
		if complete {
			marker = directPersonBucketFullMarker
		}
	}
	return fmt.Sprintf("%s%d", marker, c.compactionPersons.version)
}

func personActorColumn(columns []directColumn) int {
	return slices.IndexFunc(columns, func(col directColumn) bool { return col.name == "distinct_id" })
}

func (c *directCatalog) registerCompactionActors(ctx context.Context, rows [][]any, actor int) error {
	if c.compactionPersons == nil {
		return nil
	}
	for start := 0; start < len(rows); start += personIndexBatch {
		ids := make([]string, 0, min(personIndexBatch, len(rows)-start))
		for _, row := range rows[start:min(start+personIndexBatch, len(rows))] {
			if id, ok := row[actor].(string); ok {
				ids = append(ids, id)
			}
		}
		if err := c.compactionPersons.register(ctx, ids); err != nil {
			return err
		}
	}
	return nil
}

func (c *directCatalog) resolvedCompactionPerson(row []any, actor int) any {
	if c.compactionPersons != nil {
		if id, ok := row[actor].(string); ok {
			if person, ok := c.compactionPersons.resolve(id); ok {
				return person
			}
		}
	}
	return nil
}

func directPersonBucket(person any) int64 {
	if idx, ok := person.(int64); ok {
		return idx / directPersonBucketWidth
	}
	return -1
}

// The immutable output name is the per-file declaration consumed by readers.
// Check that it describes the same identity snapshot and ordering used to
// encode the file, not the latest catalog snapshot at install time.
func (c *directCatalog) validPersonOutput(f directFile, tier int) bool {
	if f.table.name != "current_events" {
		return true
	}
	layout := parseDirectCompactionFilename(f.path)
	if c.compactionPersons == nil {
		return !layout.persons
	}
	return layout.persons && layout.personVersion == c.compactionPersons.version &&
		layout.bucketed == c.personBucketed(tier)
}

// Only the pinned version is needed once immutable outputs have been prepared.
func (c *directCatalog) releaseCompactionPersonMap() {
	if c.compactionPersons != nil {
		c.compactionPersons.links = nil
		c.compactionPersons.indices = nil
	}
}
