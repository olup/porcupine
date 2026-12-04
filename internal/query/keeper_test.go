package query

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestPermitTiming(t *testing.T) {
	t.Parallel()
	if admissionTimeout+renewInterval+controlTimeout >= permitLifetime {
		t.Fatal("an initial acknowledgement can outlive its first renewal opportunity")
	}
	if hostedPermitReuseWindow+admissionTimeout+renewInterval+controlTimeout >= permitLifetime {
		t.Fatal("a reused permit can expire while registering a cold project and waiting for renewal")
	}
}

func TestKeeperIgnoresLateQuarantineAfterReturn(t *testing.T) {
	t.Parallel()
	m := new(keeper)
	call, cancel := context.WithCancel(t.Context())
	defer cancel()
	p := &permit{id: "permit", project: "project"}
	if err := m.start(p, cancel, time.Now().Add(time.Hour), nil, "worker", opSQL); err != nil {
		t.Fatal(err)
	}
	if err := m.returned(call, p); err != nil {
		t.Fatal(err)
	}
	m.quarantine(p.id, "native_query_unresponsive", false)
	m.quarantine(p.id, "query_permit_uncertain", true)
	if status := m.status(); status.Active != 0 || status.Unavailable() || call.Err() != nil {
		t.Fatalf("late timer or renewal failure affected returned scope: %+v", status)
	}
	m.complete(p, nil)
}

func TestKeeperQuarantineWaitsForEveryScopeAndCleanup(t *testing.T) {
	t.Parallel()
	m := new(keeper)
	call, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := &permit{id: "first", project: "project"}
	second := &permit{id: "second", project: first.project}
	for _, p := range []*permit{first, second} {
		if err := m.start(p, cancel, time.Now().Add(time.Hour), nil, "worker", opSQL); err != nil {
			t.Fatal(err)
		}
	}
	m.quarantine(first.id, "native_query_unresponsive", false)
	m.returned(call, first)
	m.returned(call, second)
	if m.allow(first.project) == nil || m.allow("other") != nil {
		t.Fatal("quarantine must remain project-local while cleanup is in progress")
	}
	if q := m.complete(first, errPermitUncertain); q != nil {
		t.Fatal("recovery started before the other scope finished cleanup")
	}
	q := m.complete(second, nil)
	if q == nil || len(q.pending) != 1 || q.pending[0] != first || m.allow(first.project) == nil {
		t.Fatalf("cleanup failure must stay fenced for recovery, got %+v", q)
	}
	m.recovered(first.project)
	if err := m.allow(first.project); err != nil {
		t.Fatal(err)
	}
}

func TestKeeperConcurrentRecoveryAdmissionAndDrain(t *testing.T) {
	t.Parallel()
	r := &Runtime{worker: "worker"}
	m := &r.keeper
	call, cancel := context.WithCancel(t.Context())
	defer cancel()
	start := func(p *permit) error {
		return m.start(p, cancel, time.Now().Add(time.Hour), nil, r.worker, opSQL)
	}
	old := &permit{id: "old", project: "project"}
	if err := start(old); err != nil {
		t.Fatal(err)
	}
	m.quarantine(old.id, "native_query_unresponsive", false)
	m.returned(call, old)
	next := &permit{id: "next", project: old.project}
	if err := start(next); err == nil {
		t.Fatal("admission crossed the cleanup fence")
	}
	if q := m.complete(old, nil); q == nil {
		t.Fatal("last completion did not schedule recovery")
	}
	var wg sync.WaitGroup
	admitted := make(chan bool, 1)
	launch := make(chan struct{})
	for _, run := range []func(){func() { m.recovered(old.project) }, func() { admitted <- start(next) == nil }, r.Drain} {
		wg.Go(func() {
			<-launch
			run()
		})
	}
	close(launch)
	wg.Wait()
	if <-admitted {
		m.returned(call, next)
		m.complete(next, nil)
	}
	if err := start(&permit{id: "after-drain", project: old.project}); err == nil {
		t.Fatal("recovery re-enabled a drained worker")
	}
	if status := m.status(); !status.Draining || status.Active != 0 || len(status.UnhealthyProjects) != 0 {
		t.Fatalf("incorrect state after concurrent recovery and drain: %+v", status)
	}
}

func TestKeeperDrainTracksEngineRetirement(t *testing.T) {
	t.Parallel()
	entered, resume := make(chan struct{}), make(chan struct{})
	r := &Runtime{worker: "worker", hosted: &hostedQueries{
		recycleEngine: func(context.Context, string) bool {
			close(entered)
			<-resume
			return true
		},
	}}
	done := make(chan bool, 1)
	go func() { done <- r.recycleHostedEngine(t.Context(), "project") }()
	<-entered
	r.Drain()
	retiring := r.RetiringEngines()
	startedAfterDrain := r.recycleHostedEngine(t.Context(), "another-project")
	close(resume)
	if retiring != 1 || startedAfterDrain || !<-done || r.RetiringEngines() != 0 {
		t.Fatal("drain must join an ongoing retirement and refuse new ones")
	}
}
