package importer

const MaxRowBytes = 1 << 20
const MaxFiles = 4096
const MaxActiveJobs = 4
const MaxSamples = 20

// Import progress is metadata only. The one incomplete row is
// bounded private resumability state, removed on completion or cancellation.
type ImportCounts struct {
	Rows       int64 `json:"rows"`
	Accepted   int64 `json:"accepted"`
	Duplicates int64 `json:"duplicates"`
	Ignored    int64 `json:"ignored"`
	Unresolved int64 `json:"unresolved"`
	Invalid    int64 `json:"invalid"`
}

type ImportRowSample struct {
	FileID    string `json:"file_id"`
	RowNumber int64  `json:"row_number"`
	Reason    string `json:"reason"`
}
