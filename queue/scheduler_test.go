package queue

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

type stubRecurringStore struct {
	calls atomic.Int32
	ch    chan struct{}
}

func (s *stubRecurringStore) ListRecurringTasks(_ context.Context, _ ListRecurringOptions) ([]RecurringTask, error) {
	return nil, nil
}

func (s *stubRecurringStore) UpsertRecurringTask(_ context.Context, _ string, task RecurringTask) (RecurringTask, error) {
	return task, nil
}

func (s *stubRecurringStore) TriggerDueRecurringTasks(_ context.Context, _ time.Time) ([]Item, error) {
	s.calls.Add(1)
	select {
	case s.ch <- struct{}{}:
	default:
	}
	return nil, nil
}

func TestStartScheduler_TriggersImmediatelyAndOnTick(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := &stubRecurringStore{ch: make(chan struct{}, 16)}
	StartScheduler(ctx, store, 15*time.Millisecond, func(err error) {
		t.Errorf("unexpected scheduler error: %v", err)
	})

	deadline := time.After(time.Second)
	for store.calls.Load() < 3 {
		select {
		case <-store.ch:
		case <-deadline:
			t.Fatalf("expected at least 3 scheduler trigger calls, got %d", store.calls.Load())
		}
	}

	cancel()
	countAtCancel := store.calls.Load()
	time.Sleep(40 * time.Millisecond)
	if after := store.calls.Load(); after > countAtCancel+1 {
		t.Fatalf("scheduler kept ticking after cancel: before=%d after=%d", countAtCancel, after)
	}
}
