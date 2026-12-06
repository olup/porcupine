package porcupine

import (
	"context"
	"database/sql"
	"math"

	"github.com/olup/porcupine/internal/acceptance"
)

const DefaultQueueMaxBytes int64 = 256 << 20

// Read capacity once under the SQLite write lock. The caller accounts for
// events added in the current batch.
func (rules *eventRules) loadLiveQueueRoom(ctx context.Context, tx *sql.Tx, project string) (liveQueueRoom, error) {
	var pending, pendingBytes, projectPending, projectPendingBytes int64
	var err error
	if rules.queueProjectMaxEvents > 0 || rules.queueProjectMaxBytes > 0 {
		pending, pendingBytes, projectPending, projectPendingBytes, err = acceptance.SQLiteQueueUsageForProject(ctx, tx, project)
	} else {
		pending, pendingBytes, err = acceptance.SQLiteQueueUsage(ctx, tx)
	}
	room := liveQueueRoom{
		events:        int64(rules.queueMax) - pending,
		bytes:         rules.queueMaxBytes - pendingBytes,
		projectEvents: math.MaxInt64,
		projectBytes:  math.MaxInt64,
	}
	if rules.queueProjectMaxEvents > 0 {
		room.projectEvents = int64(rules.queueProjectMaxEvents) - projectPending
	}
	if rules.queueProjectMaxBytes > 0 {
		room.projectBytes = rules.queueProjectMaxBytes - projectPendingBytes
	}
	return room, err
}

type liveQueueRoom struct {
	events, bytes, projectEvents, projectBytes int64
}

var (
	errQueueFull        = &acceptance.Failure{Message: "queue is full", Retry: true, Pressure: true}
	errProjectQueueFull = &acceptance.Failure{Message: "project queue is full", Retry: true, Pressure: true}
)

func (room liveQueueRoom) check(events, bytes int64) error {
	if events > room.events || bytes > room.bytes {
		return errQueueFull
	}
	if events > room.projectEvents || bytes > room.projectBytes {
		return errProjectQueueFull
	}
	return nil
}
