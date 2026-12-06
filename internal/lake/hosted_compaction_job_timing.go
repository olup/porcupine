package lake

import (
	"context"
	"sync/atomic"
	"time"
)

// HostedCompactionJobTiming separates elapsed time in successive job phases
// from work summed across concurrent readers. Prepare is the local metadata
// and setup time outside Download (GET and decode wall time) and Merge (merge,
// sort and encode wall time). The two reader work sums overlap each other and
// are not additive with the elapsed phases.
type HostedCompactionJobTiming struct {
	Prepare, Download, Merge, Upload, Commit, Native time.Duration
	DownloadWork, DecodeWork                         time.Duration
}

type hostedCompactionTiming struct {
	phases                   HostedCompactionJobTiming
	downloadWork, decodeWork atomic.Int64
}

type hostedCompactionTimingKey struct{}

func withHostedCompactionTiming(ctx context.Context, trace *hostedCompactionTiming) context.Context {
	return context.WithValue(ctx, hostedCompactionTimingKey{}, trace)
}

func hostedCompactionTimingFrom(ctx context.Context) *hostedCompactionTiming {
	trace, _ := ctx.Value(hostedCompactionTimingKey{}).(*hostedCompactionTiming)
	return trace
}

func (t *hostedCompactionTiming) recordPrepare(elapsed time.Duration) {
	t.phases.Prepare = max(0, elapsed-t.phases.Download-t.phases.Merge)
}

func (t *hostedCompactionTiming) snapshot() HostedCompactionJobTiming {
	result := t.phases
	result.DownloadWork = time.Duration(t.downloadWork.Load())
	result.DecodeWork = time.Duration(t.decodeWork.Load())
	return result
}
