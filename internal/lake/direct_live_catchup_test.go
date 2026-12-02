package lake

import (
	"sync/atomic"
	"testing"
)

func TestDirectLiveCatchupReservationBudget(t *testing.T) {
	t.Parallel()
	const uuid = "recent"
	const entryBytes = mixedHeadCatchupEntryBytes + 2*len(uuid)
	var used atomic.Int64
	used.Store(mixedHeadCatchupGroupBytes - int64(entryBytes))

	first := directLiveCatchupReservation{total: &used}
	second := directLiveCatchupReservation{total: &used}
	if !first.reserve(uuid) {
		t.Fatal("last entry within the group budget was rejected")
	}
	if second.reserve(uuid) {
		t.Fatal("accepted a member's entry after the group budget was exhausted")
	}
	first.release()
	if !second.reserve(uuid) {
		t.Fatal("a rejected member's reservation did not free the budget")
	}
}
