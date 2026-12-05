package query

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/olup/porcupine/internal/lake"
)

func testResultKey(project string, snapshot uint64, signature byte) resultKey {
	return resultKey{project: project, snapshot: snapshot, signature: [32]byte{signature}}
}

func testResult(value string) lake.AnalyticsResult {
	return lake.AnalyticsResult{
		Meta: []lake.AnalyticsResultColumn{{Name: "value", Type: "VARCHAR"}},
		Data: []map[string]json.RawMessage{{"value": json.RawMessage(value)}},
		Rows: 1, Statistics: lake.AnalyticsStatistics{Elapsed: 0.025},
	}
}

func currentResultSnapshot() bool { return true }

type resultReply struct {
	result lake.AnalyticsResult
	err    error
}

func asyncResult(cache *hostedResultCache, ctx context.Context, key resultKey, current func() bool, execute func(context.Context) (lake.AnalyticsResult, error)) <-chan resultReply {
	done := make(chan resultReply, 1)
	go func() {
		result, err := cache.Do(ctx, key, current, nil, execute)
		done <- resultReply{result, err}
	}()
	return done
}

func expectResult(t *testing.T, done <-chan resultReply, want lake.AnalyticsResult, err error) lake.AnalyticsResult {
	t.Helper()
	reply := <-done
	if !errors.Is(reply.err, err) || (err == nil && !reflect.DeepEqual(reply.result, want)) {
		t.Fatalf("result=%+v, err=%v; want %+v, %v", reply.result, reply.err, want, err)
	}
	return reply.result
}

func TestHostedResultsCoalesceAndCopies(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		metrics := map[string]int{}
		cache := newHostedResultCache(3, 4096, 4096, 2, 5, func(outcome string) {
			mu.Lock()
			defer mu.Unlock()
			metrics[outcome]++
		})
		key := testResultKey("p", 1, 1)
		release := make(chan struct{})
		source := testResult(`"good"`)
		var calls atomic.Int64
		execute := func(ctx context.Context) (lake.AnalyticsResult, error) {
			calls.Add(1)
			<-release
			return source, ctx.Err()
		}
		leader := asyncResult(cache, t.Context(), key, currentResultSnapshot, execute)
		follower := asyncResult(cache, t.Context(), key, currentResultSnapshot, execute)
		synctest.Wait()
		if entries, _, flights, waiters := cache.stats(); entries != 0 || flights != 1 || waiters != 2 || calls.Load() != 1 {
			t.Fatalf("entries %d flights %d waiters %d calls %d", entries, flights, waiters, calls.Load())
		}
		close(release)
		got := expectResult(t, leader, testResult(`"good"`), nil)
		got.Meta[0].Name = "corrupt"
		got.Data[0]["value"][1] = 'X'
		got.Data[0]["other"] = json.RawMessage("1")
		expectResult(t, follower, testResult(`"good"`), nil)
		source.Data[0]["value"][1] = 'Y'
		hit, err := cache.Do(t.Context(), key, currentResultSnapshot, nil, execute)
		if err != nil || !reflect.DeepEqual(hit, testResult(`"good"`)) {
			t.Fatalf("hit %+v, %v", hit, err)
		}
		hit.Meta[0].Type = "broken"
		hit.Data[0]["value"][1] = 'Z'
		secondHit, err := cache.Do(t.Context(), key, currentResultSnapshot, nil, execute)
		if err != nil || !reflect.DeepEqual(secondHit, testResult(`"good"`)) {
			t.Fatalf("second hit %+v, %v", secondHit, err)
		}
		if calls.Load() != 1 || metrics["miss"] != 1 || metrics["coalesced"] != 1 || metrics["hit"] != 2 {
			t.Fatalf("calls %d, outcome counts %+v", calls.Load(), metrics)
		}
		if entries, bytes, flights, waiters := cache.stats(); entries != 1 || bytes <= 0 || flights != 0 || waiters != 0 {
			t.Fatalf("entries %d bytes %d flights %d waiters %d", entries, bytes, flights, waiters)
		}
	})
}

func TestHostedResultsIndependentCancellation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cache := newHostedResultCache(0, 0, 0, 2, 3, nil)
		key := testResultKey("p", 1, 1)
		leaderCtx, stopLeader := context.WithTimeout(t.Context(), time.Second)
		defer stopLeader()
		followerCtx, stopFollower := context.WithTimeout(t.Context(), 3*time.Second)
		defer stopFollower()
		executing := make(chan context.Context, 1)
		release := make(chan struct{})
		execute := func(ctx context.Context) (lake.AnalyticsResult, error) {
			executing <- ctx
			select {
			case <-ctx.Done():
				return lake.AnalyticsResult{}, ctx.Err()
			case <-release:
				return testResult(`"good"`), nil
			}
		}
		leader := asyncResult(cache, leaderCtx, key, currentResultSnapshot, execute)
		shared := <-executing
		follower := asyncResult(cache, followerCtx, key, currentResultSnapshot, execute)
		synctest.Wait()
		time.Sleep(time.Second)
		expectResult(t, leader, lake.AnalyticsResult{}, context.DeadlineExceeded)
		if shared.Err() != nil {
			t.Fatalf("leader canceled shared execution: %v", shared.Err())
		}
		close(release)
		expectResult(t, follower, testResult(`"good"`), nil)
		<-shared.Done()
	})
}

func TestHostedResultsLastWaiterCancellationBoundsAbandonedExecution(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cache := newHostedResultCache(2, 4096, 4096, 1, 2, nil)
		key := testResultKey("p", 1, 1)
		ctx, cancel := context.WithCancel(t.Context())
		backendCancelled := make(chan struct{})
		releaseBackend := make(chan struct{})
		execute := func(ctx context.Context) (lake.AnalyticsResult, error) {
			<-ctx.Done()
			close(backendCancelled)
			<-releaseBackend
			return testResult(`"ignored cancel"`), nil
		}
		leader := asyncResult(cache, ctx, key, currentResultSnapshot, execute)
		synctest.Wait()
		cancel()
		expectResult(t, leader, lake.AnalyticsResult{}, context.Canceled)
		<-backendCancelled
		shouldNotRun := func(context.Context) (lake.AnalyticsResult, error) {
			t.Error("started an execution while abandoned flight still occupied capacity")
			return lake.AnalyticsResult{}, nil
		}
		for _, k := range []resultKey{key, testResultKey("p", 1, 2)} {
			_, err := cache.Do(t.Context(), k, currentResultSnapshot, nil, shouldNotRun)
			if !errors.Is(err, errResultFull) {
				t.Fatalf("abandoned flight not counted: %v", err)
			}
		}
		close(releaseBackend)
		synctest.Wait()
		if entries, _, flights, waiters := cache.stats(); entries != 0 || flights != 0 || waiters != 0 {
			t.Fatalf("abandoned result retained: %d entries, %d flights, %d waiters", entries, flights, waiters)
		}
	})
}

func TestHostedResultsBoundsAndAdmission(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cache := newHostedResultCache(0, 0, 0, 2, 3, nil)
		release := make(chan struct{})
		execute := func(context.Context) (lake.AnalyticsResult, error) {
			<-release
			return testResult("1"), nil
		}
		key1 := testResultKey("p", 1, 1)
		key2 := testResultKey("p", 1, 2)
		key3 := testResultKey("p", 1, 3)
		one := asyncResult(cache, t.Context(), key1, currentResultSnapshot, execute)
		two := asyncResult(cache, t.Context(), key2, currentResultSnapshot, execute)
		synctest.Wait()
		admitted := 0
		admit := func() error { admitted++; return nil }
		_, err := cache.Do(t.Context(), key3, currentResultSnapshot, admit, execute)
		if !errors.Is(err, errResultFull) || admitted != 0 {
			t.Fatalf("admission of unique key overflow: %v, admitted %d", err, admitted)
		}
		three := asyncResult(cache, t.Context(), key1, currentResultSnapshot, execute)
		synctest.Wait()
		_, err = cache.Do(t.Context(), key1, currentResultSnapshot, admit, execute)
		if !errors.Is(err, errResultFull) || admitted != 0 {
			t.Fatalf("waiter overflow: %v, admitted %d", err, admitted)
		}
		close(release)
		for _, done := range []<-chan resultReply{one, two, three} {
			expectResult(t, done, testResult("1"), nil)
		}
		refused := errors.New("usage refused")
		_, err = cache.Do(t.Context(), key1, currentResultSnapshot, func() error { return refused }, func(context.Context) (lake.AnalyticsResult, error) {
			t.Error("refused usage executed")
			return lake.AnalyticsResult{}, nil
		})
		if !errors.Is(err, refused) {
			t.Fatalf("missing usage refusal: %v", err)
		}
		_, err = cache.Do(t.Context(), key1, currentResultSnapshot, admit, execute)
		if err != nil || admitted != 1 {
			t.Fatalf("admitted %d: %v", admitted, err)
		}
	})
}

func TestHostedResultsPerFlightWaiterLimit(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cache := newHostedResultCache(0, 0, 0, 2, 100, nil)
		key := testResultKey("p", 1, 1)
		release := make(chan struct{})
		execute := func(context.Context) (lake.AnalyticsResult, error) {
			<-release
			return testResult("1"), nil
		}
		var waiting []<-chan resultReply
		for range maxResultFlightWaiters {
			waiting = append(waiting, asyncResult(cache, t.Context(), key, currentResultSnapshot, execute))
		}
		synctest.Wait()
		if _, err := cache.Do(t.Context(), key, currentResultSnapshot, nil, execute); !errors.Is(err, errResultFull) {
			t.Fatalf("per-key cap not enforced: %v", err)
		}
		close(release)
		for _, reply := range waiting {
			expectResult(t, reply, testResult("1"), nil)
		}
	})
}

func TestHostedResultsLRUAndSizeBounds(t *testing.T) {
	t.Parallel()
	keyA := testResultKey("p", 1, 1)
	keyB := testResultKey("p", 1, 2)
	keyC := testResultKey("q", 1, 1)
	result := testResult("1")
	size := analyticsResultSize(keyA, result)
	for _, caps := range []struct {
		entries int
		bytes   int64
	}{
		{entries: 2, bytes: size * 10},
		{entries: 10, bytes: size * 2},
	} {
		cache := newHostedResultCache(caps.entries, caps.bytes, size*2, 0, 8, nil)
		calls := 0
		run := func(key resultKey) {
			t.Helper()
			_, err := cache.Do(t.Context(), key, currentResultSnapshot, nil, func(context.Context) (lake.AnalyticsResult, error) {
				calls++
				return result, nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		run(keyA)
		run(keyB)
		run(keyA)
		run(keyC)
		run(keyA)
		run(keyB)
		if calls != 4 {
			t.Fatalf("LRU or key scope mismatch: %d executions", calls)
		}
		if entries, bytes, _, _ := cache.stats(); entries != 2 || bytes != size*2 {
			t.Fatalf("cache entries %d bytes %d, want 2 entries %d bytes", entries, bytes, size*2)
		}
	}
	cache := newHostedResultCache(5, size*5, size, 0, 8, nil)
	calls := 0
	for range 2 {
		_, err := cache.Do(t.Context(), keyA, currentResultSnapshot, nil, func(context.Context) (lake.AnalyticsResult, error) {
			calls++
			return testResult(`"` + strings.Repeat("x", int(size)) + `"`), nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if entries, _, _, _ := cache.stats(); entries != 0 || calls != 2 {
		t.Fatalf("oversized result cached: %d entries %d calls", entries, calls)
	}
}

func TestHostedResultsErrorsNeverCached(t *testing.T) {
	t.Parallel()
	cache := newHostedResultCache(2, 4096, 4096, 2, 3, nil)
	key := testResultKey("p", 1, 1)
	failure := errors.New("execution failed")
	var calls atomic.Int64
	for range 2 {
		_, err := cache.Do(t.Context(), key, currentResultSnapshot, nil, func(context.Context) (lake.AnalyticsResult, error) {
			calls.Add(1)
			return testResult("1"), failure
		})
		if !errors.Is(err, failure) {
			t.Fatalf("failure changed: %v", err)
		}
	}
	if entries, _, _, _ := cache.stats(); entries != 0 || calls.Load() != 2 {
		t.Fatalf("failed result cached: %d entries %d calls", entries, calls.Load())
	}
}

func TestHostedResultsSnapshotAndProjectIsolation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cache := newHostedResultCache(8, 8192, 4096, 4, 5, nil)
		var snapshot atomic.Uint64
		snapshot.Store(1)
		current := func(key resultKey) func() bool {
			return func() bool { return key.project != "p" || key.snapshot == snapshot.Load() }
		}
		oldKey := testResultKey("p", 1, 1)
		staleFlight := testResultKey("p", 1, 2)
		newKey := testResultKey("p", 2, 1)
		other := testResultKey("q", 1, 1)
		execute := func(context.Context) (lake.AnalyticsResult, error) { return testResult("1"), nil }
		for _, key := range []resultKey{oldKey, other} {
			if _, err := cache.Do(t.Context(), key, current(key), nil, execute); err != nil {
				t.Fatal(err)
			}
		}
		releaseOld := make(chan struct{})
		pending := asyncResult(cache, t.Context(), staleFlight, current(staleFlight), func(context.Context) (lake.AnalyticsResult, error) {
			<-releaseOld
			return testResult("2"), nil
		})
		synctest.Wait()
		snapshot.Store(2)
		if _, err := cache.Do(t.Context(), newKey, current(newKey), nil, execute); err != nil {
			t.Fatal(err)
		}
		if _, err := cache.Do(t.Context(), oldKey, current(oldKey), nil, execute); !errors.Is(err, errResultStale) {
			t.Fatalf("stale cache access: %v", err)
		}
		close(releaseOld)
		expectResult(t, pending, lake.AnalyticsResult{}, errResultStale)
		if entries, _, _, _ := cache.stats(); entries != 2 {
			t.Fatalf("stale completion or cross-project eviction: %d entries", entries)
		}
		shouldNotRun := func(context.Context) (lake.AnalyticsResult, error) {
			t.Error("current result should be cached")
			return testResult("2"), nil
		}
		for _, key := range []resultKey{newKey, other} {
			got, err := cache.Do(t.Context(), key, current(key), nil, shouldNotRun)
			if err != nil || !reflect.DeepEqual(got, testResult("1")) {
				t.Fatalf("current cache: %+v, %v", got, err)
			}
		}
	})
}

func TestHostedResultsCacheOnlyAndDisabled(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cache := newHostedResultCache(2, 4096, 4096, 0, 8, nil)
		key := testResultKey("p", 1, 1)
		var calls atomic.Int64
		release := make(chan struct{})
		execute := func(context.Context) (lake.AnalyticsResult, error) {
			calls.Add(1)
			<-release
			return testResult("1"), nil
		}
		one := asyncResult(cache, t.Context(), key, currentResultSnapshot, execute)
		two := asyncResult(cache, t.Context(), key, currentResultSnapshot, execute)
		synctest.Wait()
		if calls.Load() != 2 {
			t.Fatalf("cache-only executions coalesced: %d", calls.Load())
		}
		close(release)
		expectResult(t, one, testResult("1"), nil)
		expectResult(t, two, testResult("1"), nil)
		_, err := cache.Do(t.Context(), key, currentResultSnapshot, nil, execute)
		if err != nil || calls.Load() != 2 {
			t.Fatalf("cache-only did not cache: %d calls, %v", calls.Load(), err)
		}
		disabled := newHostedResultCache(0, 0, 0, 0, 0, nil)
		_, err = disabled.Do(t.Context(), key, currentResultSnapshot, nil, execute)
		if !errors.Is(err, errResultBypass) || calls.Load() != 2 {
			t.Fatalf("disabled did not bypass: %d calls, %v", calls.Load(), err)
		}
	})
}

func TestHostedResultsCacheOnlyParticipantBounds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		hitStarted, releaseHit := make(chan struct{}), make(chan struct{})
		cache := newHostedResultCache(2, 4096, 4096, 0, 1, func(outcome string) {
			if outcome == "hit" {
				close(hitStarted)
				<-releaseHit
			}
		})
		key := testResultKey("p", 1, 1)
		releaseMiss := make(chan struct{})
		execute := func(context.Context) (lake.AnalyticsResult, error) {
			<-releaseMiss
			return testResult("1"), nil
		}
		miss := asyncResult(cache, t.Context(), key, currentResultSnapshot, execute)
		synctest.Wait()
		assertFull := func() {
			t.Helper()
			if _, _, flights, waiters := cache.stats(); flights != 0 || waiters != 1 {
				t.Fatalf("cache-only flights %d, participants %d; want 0, 1", flights, waiters)
			}
			_, err := cache.Do(t.Context(), key, currentResultSnapshot, func() error {
				t.Error("admitted request beyond participant capacity")
				return nil
			}, execute)
			if !errors.Is(err, errResultFull) {
				t.Fatalf("participant cap: %v", err)
			}
		}
		assertFull()
		close(releaseMiss)
		expectResult(t, miss, testResult("1"), nil)
		hit := asyncResult(cache, t.Context(), key, currentResultSnapshot, execute)
		<-hitStarted
		assertFull()
		close(releaseHit)
		expectResult(t, hit, testResult("1"), nil)
		if _, _, flights, waiters := cache.stats(); flights != 0 || waiters != 0 {
			t.Fatalf("participant leaked: flights %d, waiters %d", flights, waiters)
		}
	})
}
