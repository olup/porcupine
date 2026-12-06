package lake

import (
	"encoding/json"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/olup/porcupine/internal/apierr"
)

// Only whole-query templates with additive per-person results may use this
// path. Any other checked SQL continues through the regular execution path.
type personBucketTemplate struct {
	name   string
	sql    string
	groups []string
	counts []string
}

const (
	bucketDailyVolumeSQL = `SELECT CAST(event_time AS DATE) AS day,
       count(*) AS total,
       count(DISTINCT nullif(person_id,'')) AS people
FROM events
WHERE event=$event
  AND event_time>=CAST($start AS TIMESTAMPTZ)
  AND event_time<CAST($end AS TIMESTAMPTZ)
GROUP BY day ORDER BY day`

	bucketOrderedFunnelSQL = `WITH event_starts AS (
  SELECT person_id,event,event_time,
         min(event_time) FILTER (WHERE event=$start_event)
           OVER (PARTITION BY person_id) AS start_time
  FROM events
  WHERE event IN ($start_event,$middle_event,$end_event)
    AND nullif(person_id,'') IS NOT NULL
), people AS (
  SELECT person_id,
         min(event_time) FILTER (WHERE event=$middle_event) AS signup_time,
         max(event_time) FILTER (WHERE event=$end_event) AS purchase_time
  FROM event_starts
  WHERE event_time BETWEEN start_time AND start_time+INTERVAL '10 minutes'
     OR (start_time IS NULL AND event=$start_event)
  GROUP BY person_id
)
SELECT count(*) AS entered,
       count(signup_time) AS signed_up,
       count(*) FILTER (WHERE purchase_time>=signup_time) AS converted
FROM people`

	bucketRetentionSQL = `WITH activity AS (
  SELECT DISTINCT person_id,CAST(event_time AS DATE) AS day FROM events
  WHERE event=$event AND nullif(person_id,'') IS NOT NULL
), cohorts AS (
  SELECT person_id,min(day) AS first_day FROM activity GROUP BY person_id
)
SELECT c.first_day AS cohort_day,date_diff('day',c.first_day,a.day) AS day_number,
       count(DISTINCT a.person_id) AS people
FROM activity a JOIN cohorts c ON a.person_id=c.person_id
GROUP BY c.first_day,day_number ORDER BY cohort_day,day_number`

	bucketRound7ThreeOriginalSQL = `WITH starts AS (
  SELECT person_id,min(event_time) AS t FROM events
  WHERE event=$start_event AND nullif(person_id,'') IS NOT NULL GROUP BY person_id
), signups AS (
  SELECT e.person_id,min(e.event_time) AS t,s.t AS start_time
  FROM events e JOIN starts s ON e.person_id=s.person_id
  WHERE e.event=$middle_event AND e.event_time>=s.t
    AND e.event_time<=s.t+INTERVAL '10 minutes'
  GROUP BY e.person_id,s.t
), conversions AS (
  SELECT DISTINCT e.person_id FROM events e JOIN signups s ON e.person_id=s.person_id
  WHERE e.event=$end_event AND e.event_time>=s.t
    AND e.event_time<=s.start_time+INTERVAL '10 minutes'
)
SELECT (SELECT count(*) FROM starts) AS entered,
       (SELECT count(*) FROM signups) AS signed_up,
       (SELECT count(*) FROM conversions) AS converted`

	bucketRound7FourOriginalSQL = `WITH starts AS (
  SELECT person_id,min(event_time) AS t FROM events
  WHERE event=$start_event AND nullif(person_id,'') IS NOT NULL GROUP BY person_id
), signups AS (
  SELECT e.person_id,min(e.event_time) AS t,s.t AS start_time
  FROM events e JOIN starts s ON e.person_id=s.person_id
  WHERE e.event=$middle_event AND e.event_time>=s.t
    AND e.event_time<=s.t+INTERVAL '10 minutes'
  GROUP BY e.person_id,s.t
), checkouts AS (
  SELECT e.person_id,min(e.event_time) AS t,s.start_time
  FROM events e JOIN signups s ON e.person_id=s.person_id
  WHERE e.event=$checkout_event AND e.event_time>=s.t
    AND e.event_time<=s.start_time+INTERVAL '10 minutes'
  GROUP BY e.person_id,s.start_time
), conversions AS (
  SELECT DISTINCT e.person_id FROM events e JOIN checkouts c ON e.person_id=c.person_id
  WHERE e.event=$end_event AND e.event_time>=c.t
    AND e.event_time<=c.start_time+INTERVAL '10 minutes'
)
SELECT (SELECT count(*) FROM starts) AS entered,
       (SELECT count(*) FROM signups) AS signed_up,
       (SELECT count(*) FROM checkouts) AS checked_out,
       (SELECT count(*) FROM conversions) AS converted`

	bucketRound7FourSQL = `WITH event_starts AS (
  SELECT person_id,event,event_time,
         min(event_time) FILTER (WHERE event=$start_event)
           OVER (PARTITION BY person_id) AS start_time
  FROM events
  WHERE event IN ($start_event,$middle_event,$checkout_event,$end_event)
    AND nullif(person_id,'') IS NOT NULL
), event_signups AS (
  SELECT person_id,event,event_time,
         min(event_time) FILTER (WHERE event=$middle_event)
           OVER (PARTITION BY person_id) AS signup_time
  FROM event_starts
  WHERE event_time BETWEEN start_time AND start_time+INTERVAL '10 minutes'
     OR (start_time IS NULL AND event=$start_event)
), people AS (
  SELECT person_id,signup_time,
         min(event_time) FILTER (WHERE event=$checkout_event AND event_time>=signup_time) AS checkout_time,
         max(event_time) FILTER (WHERE event=$end_event) AS purchase_time
  FROM event_signups
  GROUP BY person_id,signup_time
)
SELECT count(*) AS entered,
       count(signup_time) AS signed_up,
       count(checkout_time) AS checked_out,
       count(*) FILTER (WHERE purchase_time>=checkout_time) AS converted
FROM people`

	bucketHeavyFunnelSQL = `WITH event_starts AS (
 SELECT person_id,event,event_time,
 min(event_time) FILTER (WHERE event=$start_event) OVER (PARTITION BY person_id) AS start_time
 FROM events WHERE event IN ($start_event,$middle_event,$end_event) AND nullif(person_id,'') IS NOT NULL
), people AS (
 SELECT person_id, min(event_time) FILTER (WHERE event=$middle_event) AS signup_time,
 max(event_time) FILTER (WHERE event=$end_event) AS checkout_time
 FROM event_starts WHERE event_time BETWEEN start_time AND start_time+INTERVAL '1 day'
 GROUP BY person_id
)
SELECT count(*) AS entered,count(signup_time) AS signed_up,
 count(*) FILTER (WHERE checkout_time>=signup_time) AS converted FROM people`

	bucketHeavyRetentionSQL = `WITH activity AS (
 SELECT DISTINCT person_id,CAST(date_trunc('week',event_time) AS DATE) AS activity_week
 FROM events WHERE event=$event AND nullif(person_id,'') IS NOT NULL
), cohorts AS (
 SELECT person_id,min(activity_week) AS first_week FROM activity GROUP BY person_id
)
SELECT c.first_week AS cohort_week,date_diff('week',c.first_week,a.activity_week) AS week_number,
 count(DISTINCT a.person_id) AS people
FROM activity a JOIN cohorts c ON a.person_id=c.person_id
GROUP BY c.first_week,week_number ORDER BY cohort_week,week_number`

	bucketHeavyDistinctSQL = `SELECT count(DISTINCT nullif(person_id,'')) AS people FROM events`
)

// The literal variants were used by the year-long native profiling workload.
var personBucketTemplates = []personBucketTemplate{
	{"daily-volume", bucketDailyVolumeSQL, []string{"day"}, []string{"total", "people"}},
	{"ordered-funnel", bucketOrderedFunnelSQL, nil, []string{"entered", "signed_up", "converted"}},
	{"retention", bucketRetentionSQL, []string{"cohort_day", "day_number"}, []string{"people"}},
	{"round7-funnel-three-original", bucketRound7ThreeOriginalSQL, nil, []string{"entered", "signed_up", "converted"}},
	{"round7-funnel-four-original", bucketRound7FourOriginalSQL, nil, []string{"entered", "signed_up", "checked_out", "converted"}},
	{"round7-funnel-four", bucketRound7FourSQL, nil, []string{"entered", "signed_up", "checked_out", "converted"}},
	{"heavy-funnel", bucketHeavyFunnelSQL, nil, []string{"entered", "signed_up", "converted"}},
	{"heavy-retention", bucketHeavyRetentionSQL, []string{"cohort_week", "week_number"}, []string{"people"}},
	{"heavy-distinct", bucketHeavyDistinctSQL, nil, []string{"people"}},
	{"heavy-funnel-profile", strings.NewReplacer("$start_event", "'page_viewed'", "$middle_event", "'signup_started'", "$end_event", "'checkout_completed'").Replace(bucketHeavyFunnelSQL), nil, []string{"entered", "signed_up", "converted"}},
	{"heavy-retention-profile", strings.ReplaceAll(bucketHeavyRetentionSQL, "$event", "'page_viewed'"), []string{"cohort_week", "week_number"}, []string{"people"}},
}

var personBucketTemplateIndex = func() map[string]personBucketTemplate {
	result := make(map[string]personBucketTemplate, len(personBucketTemplates))
	for _, template := range personBucketTemplates {
		key, ok := personBucketTemplateKey(template.sql)
		if !ok || result[key].name != "" {
			panic("invalid or duplicate person bucket template")
		}
		result[key] = template
	}
	return result
}()

func identifyPersonBucketTemplate(rawSQL string) (personBucketTemplate, bool) {
	key, ok := personBucketTemplateKey(rawSQL)
	if !ok {
		return personBucketTemplate{}, false
	}
	template, ok := personBucketTemplateIndex[key]
	return template, ok
}

// Accept formatting changes, but preserve literal contents, identifier case,
// parameter names and token boundaries. The caller must still validate SQL
// through nativequery. Unrecognized SQL syntax is a normal optimization miss.
func personBucketTemplateKey(sql string) (string, bool) {
	if len(sql) > MaxSQLBytes {
		return "", false
	}
	sql = strings.Trim(sql, " \t\r\n")
	// Recipe examples include leading -- metadata lines. Remove only
	// complete leading line comments; do not strip comments inside literals.
	for strings.HasPrefix(sql, "--") {
		line, rest, ok := strings.Cut(sql, "\n")
		if !ok || strings.ContainsRune(strings.TrimSuffix(line, "\r"), '\r') {
			return "", false
		}
		sql = strings.TrimLeft(rest, " \t\r\n")
	}
	sql = strings.TrimSuffix(sql, ";")
	var key strings.Builder
	word := func(c byte) bool {
		return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '$'
	}
	comparison := func(c byte) bool { return c == '<' || c == '>' || c == '=' }
	for i := 0; i < len(sql); {
		start := i
		switch c := sql[i]; {
		case c == ' ' || c == '\t' || c == '\r' || c == '\n':
			i++
			continue
		case word(c):
			for i < len(sql) && word(sql[i]) {
				i++
			}
		case comparison(c):
			for i < len(sql) && comparison(sql[i]) {
				i++
			}
		case c == '\'':
			i++
			closed := false
			for i < len(sql) {
				if sql[i] == '\'' {
					i++
					if i >= len(sql) || sql[i] != '\'' {
						closed = true
						break
					}
				}
				i++
			}
			if !closed {
				return "", false
			}
		case strings.ContainsRune("(),.*+", rune(c)):
			i++
		default:
			return "", false
		}
		// Separate tokens so removing spaces cannot turn two words or comparisons
		// into a different token (e.g. "person _id" or "> =").
		key.WriteString(sql[start:i])
		key.WriteByte(0)
	}
	return key.String(), true
}

type personBucketGroup struct {
	day           string
	offset        int64
	missingOffset bool
}

type personBucketMerger struct {
	template personBucketTemplate
	limits   QueryExecutionLimits
	meta     []AnalyticsResultColumn
	rows     map[personBucketGroup]map[string]json.RawMessage
	bytes    int
	elapsed  float64
}

func newPersonBucketMerger(template personBucketTemplate, limits QueryExecutionLimits) *personBucketMerger {
	return &personBucketMerger{template: template, limits: limits, rows: make(map[personBucketGroup]map[string]json.RawMessage)}
}

func invalidPersonBucketResult() error {
	return apierr.New(503, "invalid DuckLake result")
}

func personBucketRowLimit() error {
	return apierr.Detailed(429, "result_row_limit", "analytics result row limit reached", "Reduce the result or use create-event-export for a larger CSV or JSONL export.", "")
}

func personBucketByteLimit() error {
	return apierr.Detailed(429, "result_byte_limit", "analytics result byte limit reached", "Select fewer columns or use create-event-export for a larger result.", "")
}

func personBucketInt64(raw json.RawMessage) (int64, error) {
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return 0, invalidPersonBucketResult()
	}
	number, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, invalidPersonBucketResult()
	}
	return number, nil
}

func (m *personBucketMerger) group(row map[string]json.RawMessage) (personBucketGroup, error) {
	group := personBucketGroup{}
	if len(m.template.groups) > 0 {
		value := row[m.template.groups[0]]
		if string(value) != "null" {
			if err := json.Unmarshal(value, &group.day); err != nil || group.day == "" {
				return group, invalidPersonBucketResult()
			}
		}
	}
	if len(m.template.groups) > 1 {
		value := row[m.template.groups[1]]
		if string(value) == "null" {
			group.missingOffset = true
		} else {
			offset, err := personBucketInt64(value)
			if err != nil {
				return group, err
			}
			group.offset = offset
		}
	}
	return group, nil
}

func (m *personBucketMerger) Add(partial AnalyticsResult) error {
	if len(partial.Meta) != len(m.template.groups)+len(m.template.counts) || partial.Rows != uint64(len(partial.Data)) {
		return invalidPersonBucketResult()
	}
	if m.meta == nil {
		for i, name := range m.template.groups {
			sqlType := "DATE"
			if i == 1 {
				sqlType = "BIGINT"
			}
			if partial.Meta[i] != (AnalyticsResultColumn{Name: name, Type: sqlType}) {
				return invalidPersonBucketResult()
			}
		}
		for i, name := range m.template.counts {
			if partial.Meta[len(m.template.groups)+i] != (AnalyticsResultColumn{Name: name, Type: "BIGINT"}) {
				return invalidPersonBucketResult()
			}
		}
		m.meta = slices.Clone(partial.Meta)
		metadata, _ := json.Marshal(m.meta)
		m.bytes = len(metadata) + 256
		if m.bytes > m.limits.MaxResultBytes {
			return personBucketByteLimit()
		}
	} else if !slices.Equal(m.meta, partial.Meta) {
		return invalidPersonBucketResult()
	}
	if len(m.template.groups) == 0 && len(partial.Data) != 1 {
		return invalidPersonBucketResult()
	}
	for _, row := range partial.Data {
		if len(row) != len(m.meta) {
			return invalidPersonBucketResult()
		}
		group, err := m.group(row)
		if err != nil {
			return err
		}
		merged := m.rows[group]
		if merged == nil {
			if len(m.rows) >= m.limits.MaxRows {
				return personBucketRowLimit()
			}
			merged = make(map[string]json.RawMessage, len(m.meta))
			for _, name := range m.template.groups {
				merged[name] = row[name]
			}
		} else {
			previous, _ := json.Marshal(merged)
			m.bytes -= len(previous) + 1
		}
		for _, name := range m.template.counts {
			count, err := personBucketInt64(row[name])
			if err != nil || count < 0 {
				return invalidPersonBucketResult()
			}
			if previous, exists := merged[name]; exists {
				sum, err := personBucketInt64(previous)
				if err != nil || count > math.MaxInt64-sum {
					return invalidPersonBucketResult()
				}
				count += sum
			}
			merged[name] = strconv.AppendQuote(nil, strconv.FormatInt(count, 10))
		}
		encoded, err := json.Marshal(merged)
		if err != nil {
			return invalidPersonBucketResult()
		}
		m.bytes += len(encoded) + 1
		if m.bytes > m.limits.MaxResultBytes {
			return personBucketByteLimit()
		}
		m.rows[group] = merged
	}
	m.elapsed += partial.Statistics.Elapsed
	return nil
}

// DuckDB dates are serialized as ISO dates (plus "(BC)" for years before
// 1 AD). Compare the numeric year rather than raw bytes so BC and extended
// years still follow SQL ordering. NULL sorts last, as in the query engine.
func personBucketDayOrder(day string) (int64, error) {
	switch day {
	case "":
		return math.MaxInt64, nil
	case "infinity":
		return math.MaxInt64 - 1, nil
	case "-infinity":
		return math.MinInt64, nil
	}
	date, bc := strings.CutSuffix(day, " (BC)")
	parts := strings.Split(date, "-")
	if len(parts) != 3 {
		return 0, invalidPersonBucketResult()
	}
	year, err1 := strconv.ParseInt(parts[0], 10, 32)
	month, err2 := strconv.ParseInt(parts[1], 10, 32)
	dayNumber, err3 := strconv.ParseInt(parts[2], 10, 32)
	if err1 != nil || err2 != nil || err3 != nil {
		return 0, invalidPersonBucketResult()
	}
	if bc {
		year = 1 - year
	}
	return year*10000 + month*100 + dayNumber, nil
}

func (m *personBucketMerger) Result() (AnalyticsResult, error) {
	if m.meta == nil {
		return AnalyticsResult{}, invalidPersonBucketResult()
	}
	type orderedGroup struct {
		key      personBucketGroup
		dayOrder int64
	}
	ordered := make([]orderedGroup, 0, len(m.rows))
	for key := range m.rows {
		dayOrder, err := personBucketDayOrder(key.day)
		if err != nil {
			return AnalyticsResult{}, err
		}
		ordered = append(ordered, orderedGroup{key, dayOrder})
	}
	sort.Slice(ordered, func(i, j int) bool {
		a, b := ordered[i], ordered[j]
		if a.dayOrder != b.dayOrder {
			return a.dayOrder < b.dayOrder
		}
		if a.key.missingOffset != b.key.missingOffset {
			return !a.key.missingOffset
		}
		return a.key.offset < b.key.offset
	})
	result := AnalyticsResult{Meta: m.meta, Data: make([]map[string]json.RawMessage, 0, len(ordered)), Rows: uint64(len(ordered)), Statistics: AnalyticsStatistics{Elapsed: m.elapsed}}
	for _, group := range ordered {
		result.Data = append(result.Data, m.rows[group.key])
	}
	return result, nil
}
