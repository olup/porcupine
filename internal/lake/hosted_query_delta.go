package lake

import "time"

// hostedQueryDelta describes one committed direct write against an exact
// predecessor. The JSON payloads are the ones sent to PostgreSQL to register
// the files and statistics.
type hostedQueryDelta struct {
	scope                            HostedProjectScope
	from, to                         directSnapshot
	files, columnStats, deleteFiles  string
	retiredDataIDs, retiredDeleteIDs []int64
	compaction                       bool
}

func (s directSnapshot) advance(fileCount int64, committedAt time.Time) directSnapshot {
	s.id++
	s.nextFileID += fileCount
	s.time = committedAt.UTC()
	return s
}
