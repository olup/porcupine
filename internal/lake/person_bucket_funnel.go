package lake

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"math"
	"strings"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

const personFunnelFunction = "pc_person_funnel"

// Use only for recognized whole-query templates, after public SQL validation.
// Grouping produces one sorted list per resolved person instead of buffering
// every matching row in one or more window operators.
func personBucketFunnelSQL(template personBucketTemplate) (string, bool) {
	stages := []string{"$start_event", "$middle_event", "$end_event"}
	window := (10 * time.Minute).Microseconds()
	includeNullStart := true
	switch template.name {
	case "ordered-funnel", "round7-funnel-three-original":
	case "round7-funnel-four-original", "round7-funnel-four":
		stages = []string{"$start_event", "$middle_event", "$checkout_event", "$end_event"}
	case "heavy-funnel", "heavy-funnel-profile":
		window = (24 * time.Hour).Microseconds() // query-owned engines always use UTC
		includeNullStart = false
		if template.name == "heavy-funnel-profile" {
			stages = []string{"'page_viewed'", "'signup_started'", "'checkout_completed'"}
		}
	default:
		return "", false
	}
	masks := make([]string, len(stages))
	counts := make([]string, len(stages))
	for i, stage := range stages {
		// Separate conditions, not a CASE chain: one event can match several stages.
		masks[i] = fmt.Sprintf("CASE WHEN event=%s THEN %d ELSE 0 END", stage, 1<<i)
		counts[i] = fmt.Sprintf("count(*) FILTER (WHERE stage>=%d) AS %s", i+1, template.counts[i])
	}
	return fmt.Sprintf(`WITH people AS (
 SELECT person_id,%s(
   list(struct_pack(t:=event_time,mask:=CAST((%s) AS UTINYINT)) ORDER BY event_time NULLS LAST),
   %d::UTINYINT,%d::BIGINT,%t
 ) AS stage
 FROM events
 WHERE event IN (%s) AND nullif(person_id,'') IS NOT NULL
 GROUP BY person_id
)
SELECT %s FROM people`, personFunnelFunction, strings.Join(masks, "+"), len(stages), window, includeNullStart,
		strings.Join(stages, ","), strings.Join(counts, ",")), true
}

type personFunnelScalar struct {
	config duckdb.ScalarFuncConfig
}

func (f *personFunnelScalar) Config() duckdb.ScalarFuncConfig { return f.config }

func (*personFunnelScalar) Executor() duckdb.ScalarFuncExecutor {
	return duckdb.ScalarFuncExecutor{RowContextExecutor: personFunnelScore}
}

func registerPersonFunnel(ctx context.Context, db *sql.DB) error {
	timestamp, err := duckdb.NewTypeInfo(duckdb.TYPE_TIMESTAMP_TZ)
	if err != nil {
		return err
	}
	mask, err := duckdb.NewTypeInfo(duckdb.TYPE_UTINYINT)
	if err != nil {
		return err
	}
	duration, err := duckdb.NewTypeInfo(duckdb.TYPE_BIGINT)
	if err != nil {
		return err
	}
	includeNull, err := duckdb.NewTypeInfo(duckdb.TYPE_BOOLEAN)
	if err != nil {
		return err
	}
	t, err := duckdb.NewStructEntry(timestamp, "t")
	if err != nil {
		return err
	}
	m, err := duckdb.NewStructEntry(mask, "mask")
	if err != nil {
		return err
	}
	entry, err := duckdb.NewStructInfo(t, m)
	if err != nil {
		return err
	}
	list, err := duckdb.NewListInfo(entry)
	if err != nil {
		return err
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return duckdb.RegisterScalarUDF(conn, personFunnelFunction, &personFunnelScalar{
		config: duckdb.ScalarFuncConfig{
			InputTypeInfos: []duckdb.TypeInfo{list, mask, duration, includeNull},
			ResultTypeInfo: mask,
		},
	})
}

// The input list has a trusted, registered type and ascending timestamp order.
// Keep only the first viable start and consume all stages in order. A timestamp
// tie is an unordered set of events: every matching stage can be used there.
func personFunnelScore(ctx context.Context, values []driver.Value) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	events := values[0].([]any)
	steps := values[1].(uint8)
	window := uint64(values[2].(int64))
	includeNullStart := values[3].(bool)

	var reached uint8
	var start, at int64
	var mask uint8
	advance := func() {
		for reached < steps && mask&(1<<reached) != 0 {
			if reached == 0 {
				start = at
			}
			reached++
		}
	}
	for i, raw := range events {
		if i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		event := raw.(map[string]any)
		bits := event["mask"].(uint8)
		if event["t"] == nil {
			advance()
			// min(event_time) ignores NULL. Only the non-heavy templates
			// count people with a start event and no known start time.
			if reached == 0 && includeNullStart && bits&1 != 0 {
				return uint8(1), nil
			}
			mask = 0
			continue
		}
		t := event["t"].(time.Time).UnixMicro()
		if mask != 0 && t != at {
			advance()
			mask = 0
		}
		if reached == steps {
			return reached, nil
		}
		// Subtract in unsigned arithmetic to avoid overflow between distant
		// timestamps. DuckDB's infinity timestamps only match their own time,
		// because adding a finite interval to infinity leaves it unchanged.
		if reached > 0 && t != start && (start == -math.MaxInt64 || t == math.MaxInt64 || uint64(t)-uint64(start) > window) {
			return reached, nil
		}
		at = t
		mask |= bits
	}
	advance()
	return reached, nil
}
