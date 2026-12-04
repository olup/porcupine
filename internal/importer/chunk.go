package importer

type ChunkState struct {
	FileID, Kind, Format string
	LineNumber           int64
	Tail                 []byte
	Discarding           bool
	Counts               ImportCounts
}
type RowFailure struct {
	Position int64
	Reason   string
}

type Chunk struct {
	State     ChunkState
	Rows      []Row
	Positions []int64
	Samples   []ImportRowSample
	Failures  []RowFailure
}
