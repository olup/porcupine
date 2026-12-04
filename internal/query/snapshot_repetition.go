package query

import (
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"sync"

	"github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/observability"
)

const snapshotReadHistoryLimit = 256

type snapshotComparison uint8

const (
	snapshotFirst snapshotComparison = iota
	snapshotSame
	snapshotChanged
)

var snapshotComparisonNames = [...]string{"first", "same", "changed"}

type snapshotRead struct {
	query, snapshot [sha256.Size]byte
}

type snapshotReadHistory struct {
	mu      sync.Mutex
	recent  list.List
	byQuery map[[sha256.Size]byte]*list.Element
	metrics [len(snapshotComparisonNames)]observability.CounterMetric
}

func (h *snapshotReadHistory) bindMetrics(registry *observability.Registry) {
	if registry != nil {
		for i, name := range snapshotComparisonNames {
			h.metrics[i] = registry.BindCounter("porcupine_query_snapshot_reads_total", observability.Label{Name: "snapshot", Value: name})
		}
	}
}

func (h *snapshotReadHistory) observe(query, snapshot [sha256.Size]byte) snapshotComparison {
	h.mu.Lock()
	defer h.mu.Unlock()
	if element := h.byQuery[query]; element != nil {
		read := element.Value.(*snapshotRead)
		h.recent.MoveToFront(element)
		if read.snapshot == snapshot {
			return snapshotSame
		}
		read.snapshot = snapshot
		return snapshotChanged
	}
	if h.byQuery == nil {
		h.byQuery = make(map[[sha256.Size]byte]*list.Element, snapshotReadHistoryLimit)
	}
	if h.recent.Len() == snapshotReadHistoryLimit {
		oldest := h.recent.Back()
		read := oldest.Value.(*snapshotRead)
		delete(h.byQuery, read.query)
		*read = snapshotRead{query: query, snapshot: snapshot}
		h.recent.MoveToFront(oldest)
		h.byQuery[query] = oldest
	} else {
		h.byQuery[query] = h.recent.PushFront(&snapshotRead{query: query, snapshot: snapshot})
	}
	return snapshotFirst
}

func snapshotSQLKey(read sqlReadKey, canonicalDigest [sha256.Size]byte) [sha256.Size]byte {
	var buffer [256]byte
	fields := append(buffer[:0], read.scope[:]...)
	fields = append(fields, read.parameters[:]...)
	fields = append(fields, canonicalDigest[:]...)
	fields = binary.LittleEndian.AppendUint64(fields, uint64(read.from.Unix()))
	fields = binary.LittleEndian.AppendUint64(fields, uint64(read.to.Unix()))
	fields = binary.LittleEndian.AppendUint32(fields, uint32(read.from.Nanosecond()))
	fields = binary.LittleEndian.AppendUint32(fields, uint32(read.to.Nanosecond()))
	fields = append(fields, read.project...)
	return sha256.Sum256(fields)
}

func (r *Runtime) observeSnapshotRead(key sqlReadKey, canonicalDigest [sha256.Size]byte, snapshot lake.InteractiveSnapshot, err error) {
	if err != nil || r.metrics.Registry == nil || canonicalDigest == ([sha256.Size]byte{}) || !snapshot.Valid() {
		return
	}
	history := &r.hosted.snapshotReads
	comparison := history.observe(snapshotSQLKey(key, canonicalDigest), snapshot.Digest())
	r.metrics.AddCounter(history.metrics[comparison], 1)
}
