package queue

import (
	"context"
	"time"
)

// DefaultSchedulerInterval is the default polling interval for recurring task triggers.
const DefaultSchedulerInterval = 15 * time.Second

// StartScheduler launches a background goroutine that triggers due recurring
// tasks immediately and on every tick of interval until ctx is cancelled.
func StartScheduler(ctx context.Context, store RecurringStore, interval time.Duration, onErr func(error)) {
	if store == nil {
		return
	}
	if interval <= 0 {
		interval = DefaultSchedulerInterval
	}

	type dueDeliverer interface {
		DeliverDueItems(ctx context.Context, now time.Time) ([]Item, error)
	}

	trigger := func() {
		if ctx.Err() != nil {
			return
		}
		now := time.Now().UTC()
		if _, err := store.TriggerDueRecurringTasks(ctx, now); err != nil && onErr != nil {
			onErr(err)
		}
		if dd, ok := store.(dueDeliverer); ok {
			if _, err := dd.DeliverDueItems(ctx, now); err != nil && onErr != nil {
				onErr(err)
			}
		}
	}

	go func() {
		trigger()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				trigger()
			}
		}
	}()
}
