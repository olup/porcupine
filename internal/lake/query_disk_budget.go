package lake

import "math"

func queryDiskBytes(blocks, blockSize int64) int64 {
	if blocks <= 0 || blockSize <= 0 {
		return 0
	}
	if blocks > math.MaxInt64/blockSize {
		return math.MaxInt64
	}
	return blocks * blockSize
}

func queryDiskShare(available int64, percent int) int64 {
	return available/100*int64(percent) + available%100*int64(percent)/100
}

// A fixed override still keeps a small free-disk reserve. Automatic sizing
// keeps the unallocated share of startup free space available to other work.
func queryParquetDiskBudget(available, fixed int64, share int) (limit, headroom int64) {
	if fixed > 0 {
		return fixed, min(1<<30, available/10)
	}
	automatic := queryDiskShare(available, share)
	return min(int64(MaxDuckLakeQueryParquetCacheMB)<<20, automatic), available - automatic
}
