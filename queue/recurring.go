// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package queue

import (
	"cmp"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"
)

// ValidateRecurringInput normalizes and validates a recurring task input.
func ValidateRecurringInput(identity string, task RecurringTask) (string, RecurringTask, error) {
	identity = strings.TrimSpace(identity)
	if identity == "" {
		return "", RecurringTask{}, errors.New("identity is required")
	}
	task.ID = strings.TrimSpace(task.ID)
	task.Title = strings.TrimSpace(task.Title)
	if task.Title == "" {
		return "", RecurringTask{}, errors.New("title is required")
	}
	task.Schedule = strings.TrimSpace(task.Schedule)
	if err := ValidateSchedule(task.Schedule); err != nil {
		return "", RecurringTask{}, err
	}
	task.Owner = strings.TrimSpace(task.Owner)
	task.Assignee = strings.TrimSpace(task.Assignee)
	return identity, task, nil
}

// PrepareRecurringUpsert prepares a recurring task for insertion or update.
func PrepareRecurringUpsert(identity string, task RecurringTask, existing *RecurringTask, now time.Time) (RecurringTask, error) {
	stored := task.Clone()
	stored.UpdatedAt = now

	if existing == nil {
		if stored.Owner == "" {
			stored.Owner = identity
		}
		next, err := NextRunTime(stored.Schedule, now)
		if err != nil {
			return RecurringTask{}, err
		}
		stored.NextRunAt = next
		return stored, nil
	}

	if stored.Owner == "" {
		stored.Owner = existing.Owner
		if stored.Owner == "" {
			stored.Owner = identity
		}
	}
	stored.LastRunAt = existing.LastRunAt

	// Recompute NextRunAt if schedule changed, unpaused, or NextRunAt wasn't set.
	if stored.Schedule != existing.Schedule || (existing.Paused && !stored.Paused) || existing.NextRunAt.IsZero() {
		next, err := NextRunTime(stored.Schedule, now)
		if err != nil {
			return RecurringTask{}, err
		}
		stored.NextRunAt = next
	} else {
		stored.NextRunAt = existing.NextRunAt
	}
	return stored, nil
}

// FilterRecurringTasks filters and sorts recurring tasks according to opts.
func FilterRecurringTasks(tasks []RecurringTask, opts ListRecurringOptions) ([]RecurringTask, error) {
	opts.Identity = strings.TrimSpace(opts.Identity)
	if opts.Identity == "" {
		return nil, errors.New("identity is required")
	}
	ownerFilter := strings.TrimSpace(opts.Owner)
	allOwners := opts.AllOwners || ownerFilter == "*"

	matched := make([]RecurringTask, 0, len(tasks))
	for _, rt := range tasks {
		if !opts.IncludePaused && rt.Paused {
			continue
		}
		if !allOwners {
			if ownerFilter != "" {
				if rt.Owner != ownerFilter {
					continue
				}
			} else if rt.Owner != opts.Identity && rt.Assignee != opts.Identity {
				continue
			}
		}
		matched = append(matched, rt.Clone())
	}

	slices.SortFunc(matched, func(a, b RecurringTask) int {
		if a.Paused != b.Paused {
			if a.Paused {
				return 1
			}
			return -1
		}
		if c := a.NextRunAt.Compare(b.NextRunAt); c != 0 {
			return c
		}
		return cmp.Compare(a.Title, b.Title)
	})
	return matched, nil
}

// BuildTriggeredInboxItem constructs a new Inbox item spawned from a recurring task.
func BuildTriggeredInboxItem(rt RecurringTask, now time.Time) Item {
	data := maps.Clone(rt.Data)
	if data == nil {
		data = make(map[string]any, 1)
	}
	data["recurring_task_id"] = rt.ID
	return Item{
		Title:     rt.Title,
		Status:    StatusOpen,
		Queue:     QueueInbox,
		Text:      rt.Text,
		Data:      data,
		Links:     slices.Clone(rt.Links),
		Owner:     rt.Owner,
		Assignee:  rt.Assignee,
		UpdatedAt: now,
	}
}
