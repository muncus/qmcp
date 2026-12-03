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
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestJSONLStore_InsertAndDefaults(t *testing.T) {
	ctx := context.Background()
	storeFile := filepath.Join(t.TempDir(), "items.jsonl")
	s, err := NewJSONLStore(storeFile)
	if err != nil {
		t.Fatalf("NewJSONLStore failed: %v", err)
	}

	fixedTime := time.Date(2026, 11, 5, 16, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return fixedTime }

	it1, err := s.UpsertItem(ctx, "alice", Item{
		Title: "First task",
		Text:  "Details for task 1",
		Data:  map[string]any{"priority": "high"},
		Links: []string{"https://example.com/1"},
	})
	if err != nil {
		t.Fatalf("UpsertItem insert failed: %v", err)
	}

	if it1.ID == "" {
		t.Errorf("expected generated ID, got empty")
	}
	if it1.Queue != QueueInbox {
		t.Errorf("expected default queue %q, got %q", QueueInbox, it1.Queue)
	}
	if it1.Status != StatusOpen {
		t.Errorf("expected default status %q, got %q", StatusOpen, it1.Status)
	}
	if it1.Owner != "alice" {
		t.Errorf("expected default owner 'alice', got %q", it1.Owner)
	}
	if it1.Position != 1 {
		t.Errorf("expected position 1, got %d", it1.Position)
	}
	if !it1.UpdatedAt.Equal(fixedTime) {
		t.Errorf("expected UpdatedAt %v, got %v", fixedTime, it1.UpdatedAt)
	}

	// Insert second item without position -> should append at position 2.
	it2, err := s.UpsertItem(ctx, "alice", Item{
		Title: "Second task",
	})
	if err != nil {
		t.Fatalf("UpsertItem 2 failed: %v", err)
	}
	if it2.Position != 2 {
		t.Errorf("expected position 2, got %d", it2.Position)
	}

	// Insert third item at position 1 -> should shift it1 and it2.
	it3, err := s.UpsertItem(ctx, "alice", Item{
		Title:    "Urgent task",
		Position: 1,
	})
	if err != nil {
		t.Fatalf("UpsertItem 3 failed: %v", err)
	}
	if it3.Position != 1 {
		t.Errorf("expected position 1, got %d", it3.Position)
	}

	items, err := s.GetQueue(ctx, GetQueueOptions{
		Identity: "alice",
		Queue:    QueueInbox,
	})
	if err != nil {
		t.Fatalf("GetQueue failed: %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("expected 3 items, got %d", len(items))
	}
	wantTitles := []string{"Urgent task", "First task", "Second task"}
	for i, want := range wantTitles {
		wantPos := i + 1
		if items[i].Title != want {
			t.Errorf("index %d: want title %q, got %q", i, want, items[i].Title)
		}
		if items[i].Position != wantPos {
			t.Errorf("index %d: want position %d, got %d", i, wantPos, items[i].Position)
		}
	}

	// Reload from disk and verify state persisted identically.
	s2, err := NewJSONLStore(storeFile)
	if err != nil {
		t.Fatalf("reload NewJSONLStore failed: %v", err)
	}
	reloaded, err := s2.GetQueue(ctx, GetQueueOptions{
		Identity: "alice",
		Queue:    QueueInbox,
	})
	if err != nil {
		t.Fatalf("GetQueue on reloaded store failed: %v", err)
	}
	if len(reloaded) != 3 {
		t.Fatalf("expected 3 items after reload, got %d", len(reloaded))
	}
	for i, want := range wantTitles {
		wantPos := i + 1
		if reloaded[i].Title != want || reloaded[i].Position != wantPos {
			t.Errorf("reloaded[%d]: got (%q, pos %d), want (%q, pos %d)", i, reloaded[i].Title, reloaded[i].Position, want, wantPos)
		}
	}
}

func TestJSONLStore_ReplaceUpdateReorderAndAutoArchive(t *testing.T) {
	ctx := context.Background()
	s, err := NewJSONLStore(filepath.Join(t.TempDir(), "items.jsonl"))
	if err != nil {
		t.Fatalf("NewJSONLStore failed: %v", err)
	}

	a, _ := s.UpsertItem(ctx, "alice", Item{
		Title: "Task A",
		Text:  "Initial text",
		Data:  map[string]any{"k": "v"},
		Links: []string{"link-a"},
	})
	b, _ := s.UpsertItem(ctx, "alice", Item{
		Title: "Task B",
	})
	c, _ := s.UpsertItem(ctx, "alice", Item{
		Title: "Task C",
	})

	// Move Task C to position 2 within Inbox.
	updatedC, err := s.UpsertItem(ctx, "alice", Item{
		ID:       c.ID,
		Title:    "Task C",
		Position: 2,
		Status:   StatusInProgress,
	})
	if err != nil {
		t.Fatalf("update C failed: %v", err)
	}
	if updatedC.Title != "Task C" || updatedC.Position != 2 || updatedC.Status != StatusInProgress {
		t.Errorf("unexpected updatedC: %+v", updatedC)
	}

	inbox, _ := s.GetQueue(ctx, GetQueueOptions{Identity: "alice", Queue: QueueInbox})
	if len(inbox) != 3 || inbox[0].ID != a.ID || inbox[1].ID != c.ID || inbox[2].ID != b.ID {
		t.Fatalf("unexpected order after reorder: %+v", inbox)
	}

	// Mark Task A as done -> should automatically move to Archive and renumber Inbox.
	a.Status = StatusDone
	a.Position = 0
	archivedA, err := s.UpsertItem(ctx, "alice", a)
	if err != nil {
		t.Fatalf("archive A failed: %v", err)
	}
	if archivedA.Queue != QueueArchive {
		t.Errorf("expected QueueArchive on done status, got %q", archivedA.Queue)
	}
	if archivedA.Position != 1 {
		t.Errorf("expected position 1 in Archive, got %d", archivedA.Position)
	}

	inbox, _ = s.GetQueue(ctx, GetQueueOptions{Identity: "alice", Queue: QueueInbox})
	if len(inbox) != 2 || inbox[0].ID != c.ID || inbox[0].Position != 1 || inbox[1].ID != b.ID || inbox[1].Position != 2 {
		t.Fatalf("unexpected Inbox after auto-archive: %+v", inbox)
	}

	archive, _ := s.GetQueue(ctx, GetQueueOptions{Identity: "alice", Queue: QueueArchive})
	if len(archive) != 1 || archive[0].ID != a.ID || archive[0].Position != 1 {
		t.Fatalf("unexpected Archive contents: %+v", archive)
	}
}

func TestJSONLStore_MultiUserFilteringAndPagination(t *testing.T) {
	ctx := context.Background()
	s, err := NewJSONLStore("")
	if err != nil {
		t.Fatalf("NewJSONLStore failed: %v", err)
	}

	// Alice inserts 2 items in Inbox; Bob inserts 1 item in Inbox and 1 in Outbox.
	_, _ = s.UpsertItem(ctx, "alice", Item{Title: "Alice 1"})
	_, _ = s.UpsertItem(ctx, "bob", Item{Title: "Bob 1"})
	_, _ = s.UpsertItem(ctx, "alice", Item{Title: "Alice 2", Status: StatusBlocked})
	_, _ = s.UpsertItem(ctx, "bob", Item{Title: "Bob Outbox", Queue: QueueOutbox})

	summaries, err := s.ListQueues(ctx, "alice")
	if err != nil {
		t.Fatalf("ListQueues failed: %v", err)
	}
	if len(summaries) != 5 {
		t.Fatalf("expected 5 queues, got %d", len(summaries))
	}
	if summaries[0].Name != QueueNeedsAttention || summaries[0].TotalCount != 0 || summaries[0].CallerCount != 0 {
		t.Errorf("unexpected Needs Attention summary for alice: %+v", summaries[0])
	}
	if summaries[1].Name != QueueInbox || summaries[1].TotalCount != 3 || summaries[1].CallerCount != 2 {
		t.Errorf("unexpected Inbox summary for alice: %+v", summaries[1])
	}
	if summaries[2].Name != QueueOutbox || summaries[2].TotalCount != 1 || summaries[2].CallerCount != 0 {
		t.Errorf("unexpected Outbox summary for alice: %+v", summaries[2])
	}

	// Default GetQueue for alice returns only alice's 2 items.
	aliceInbox, err := s.GetQueue(ctx, GetQueueOptions{Identity: "alice", Queue: QueueInbox})
	if err != nil {
		t.Fatalf("GetQueue alice failed: %v", err)
	}
	if len(aliceInbox) != 2 {
		t.Fatalf("expected 2 items for alice, got %d", len(aliceInbox))
	}
	// Global 1-indexed positions are preserved (1 and 3).
	if aliceInbox[0].Position != 1 || aliceInbox[1].Position != 3 {
		t.Errorf("expected global positions 1 and 3, got %d and %d", aliceInbox[0].Position, aliceInbox[1].Position)
	}

	// GetQueue with AllOwners returns all 3 items.
	allInbox, err := s.GetQueue(ctx, GetQueueOptions{Identity: "alice", Queue: QueueInbox, AllOwners: true})
	if err != nil {
		t.Fatalf("GetQueue all owners failed: %v", err)
	}
	if len(allInbox) != 3 {
		t.Fatalf("expected 3 items across all owners, got %d", len(allInbox))
	}

	// Filter by status=blocked.
	blockedInbox, err := s.GetQueue(ctx, GetQueueOptions{Identity: "alice", Queue: QueueInbox, Status: StatusBlocked})
	if err != nil {
		t.Fatalf("GetQueue status filter failed: %v", err)
	}
	if len(blockedInbox) != 1 || blockedInbox[0].Title != "Alice 2" {
		t.Errorf("unexpected blocked items: %+v", blockedInbox)
	}

	// Pagination (Offset=1, Limit=1 on allInbox).
	page, err := s.GetQueue(ctx, GetQueueOptions{Identity: "alice", Queue: QueueInbox, Owner: "*", Offset: 1, Limit: 1})
	if err != nil {
		t.Fatalf("GetQueue pagination failed: %v", err)
	}
	if len(page) != 1 || page[0].Title != "Bob 1" {
		t.Errorf("unexpected paginated result: %+v", page)
	}
}

func TestJSONLStore_OwnerAndAssigneeSplit(t *testing.T) {
	ctx := context.Background()
	s, err := NewJSONLStore("")
	if err != nil {
		t.Fatalf("NewJSONLStore failed: %v", err)
	}

	// Alice creates a task in Inbox.
	created, err := s.UpsertItem(ctx, "alice", Item{
		Title: "Build feature X",
	})
	if err != nil {
		t.Fatalf("UpsertItem create failed: %v", err)
	}
	if created.Owner != "alice" || created.Assignee != "" {
		t.Fatalf("expected Owner='alice' and Assignee='', got Owner=%q Assignee=%q", created.Owner, created.Assignee)
	}

	// Agent claims the task by setting status=in_progress without specifying Owner or Assignee.
	// Owner should remain 'alice' and Assignee should auto-default to 'agent-1'.
	claimed, err := s.UpsertItem(ctx, "agent-1", Item{
		ID:     created.ID,
		Title:  created.Title,
		Status: StatusInProgress,
	})
	if err != nil {
		t.Fatalf("UpsertItem claim failed: %v", err)
	}
	if claimed.Owner != "alice" {
		t.Errorf("expected Owner 'alice' to be preserved, got %q", claimed.Owner)
	}
	if claimed.Assignee != "agent-1" {
		t.Errorf("expected Assignee to auto-default to 'agent-1' on in_progress, got %q", claimed.Assignee)
	}

	// Both 'alice' (owner) and 'agent-1' (assignee) should see CallerCount=1 and see the item in default GetQueue.
	for _, who := range []string{"alice", "agent-1"} {
		summaries, err := s.ListQueues(ctx, who)
		if err != nil {
			t.Fatalf("ListQueues(%q) failed: %v", who, err)
		}
		if summaries[1].Name != QueueInbox || summaries[1].CallerCount != 1 {
			t.Errorf("expected Inbox CallerCount=1 for %q, got %+v", who, summaries[1])
		}
		qItems, err := s.GetQueue(ctx, GetQueueOptions{Identity: who, Queue: QueueInbox})
		if err != nil {
			t.Fatalf("GetQueue(%q) failed: %v", who, err)
		}
		if len(qItems) != 1 || qItems[0].ID != created.ID {
			t.Errorf("expected %q to see item %q in default GetQueue, got %+v", who, created.ID, qItems)
		}
	}

	// Explicit filter by Assignee.
	byAssignee, err := s.GetQueue(ctx, GetQueueOptions{Identity: "bob", Queue: QueueInbox, Assignee: "agent-1"})
	if err != nil {
		t.Fatalf("GetQueue(Assignee='agent-1') failed: %v", err)
	}
	if len(byAssignee) != 1 || byAssignee[0].ID != created.ID {
		t.Errorf("expected 1 item when filtering by Assignee='agent-1', got %+v", byAssignee)
	}
}

func TestJSONLStore_RecurringTasksLifecycleAndTrigger(t *testing.T) {
	ctx := context.Background()
	storeFile := filepath.Join(t.TempDir(), "items.jsonl")
	s, err := NewJSONLStore(storeFile)
	if err != nil {
		t.Fatalf("NewJSONLStore failed: %v", err)
	}

	now := time.Date(2026, 11, 17, 10, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return now }

	rt, err := s.UpsertRecurringTask(ctx, "alice", RecurringTask{
		Title:    "Daily standup",
		Text:     "Check metrics and queue",
		Schedule: "@hourly",
		Assignee: "agy-qmcp",
		Data:     map[string]any{"kind": "standup"},
	})
	if err != nil {
		t.Fatalf("UpsertRecurringTask failed: %v", err)
	}
	if rt.ID == "" || rt.Owner != "alice" || rt.Paused {
		t.Fatalf("unexpected recurring task: %+v", rt)
	}
	wantNext := time.Date(2026, 11, 17, 11, 0, 0, 0, time.UTC)
	if !rt.NextRunAt.Equal(wantNext) {
		t.Errorf("expected NextRunAt=%v, got %v", wantNext, rt.NextRunAt)
	}

	// Not due yet at 10:30.
	spawned, err := s.TriggerDueRecurringTasks(ctx, now.Add(30*time.Minute))
	if err != nil || len(spawned) != 0 {
		t.Fatalf("expected 0 spawned items before due time, got %d (err=%v)", len(spawned), err)
	}

	// Due at 11:00 -> spawns Inbox item and advances NextRunAt to 12:00.
	fireTime := wantNext
	spawned, err = s.TriggerDueRecurringTasks(ctx, fireTime)
	if err != nil {
		t.Fatalf("TriggerDueRecurringTasks failed: %v", err)
	}
	if len(spawned) != 1 {
		t.Fatalf("expected 1 spawned item, got %d", len(spawned))
	}
	if spawned[0].Queue != QueueInbox || spawned[0].Status != StatusOpen || spawned[0].Owner != "alice" || spawned[0].Assignee != "agy-qmcp" {
		t.Errorf("unexpected spawned item: %+v", spawned[0])
	}
	if spawned[0].Data["recurring_task_id"] != rt.ID {
		t.Errorf("expected recurring_task_id=%q in spawned item data, got %+v", rt.ID, spawned[0].Data)
	}

	// Reload from disk and verify recurring task persisted with updated NextRunAt & LastRunAt.
	s2, err := NewJSONLStore(storeFile)
	if err != nil {
		t.Fatalf("reload NewJSONLStore failed: %v", err)
	}
	tasks, err := s2.ListRecurringTasks(ctx, ListRecurringOptions{Identity: "alice", IncludePaused: true})
	if err != nil || len(tasks) != 1 {
		t.Fatalf("expected 1 recurring task after reload, got %+v (err=%v)", tasks, err)
	}
	wantNext2 := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	if !tasks[0].NextRunAt.Equal(wantNext2) || !tasks[0].LastRunAt.Equal(fireTime) {
		t.Errorf("unexpected timestamps after trigger: NextRunAt=%v LastRunAt=%v", tasks[0].NextRunAt, tasks[0].LastRunAt)
	}

	// Pause the task -> should not trigger at 12:00 and should be excluded when IncludePaused is false.
	rt.Paused = true
	if _, err := s2.UpsertRecurringTask(ctx, "alice", rt); err != nil {
		t.Fatalf("pause UpsertRecurringTask failed: %v", err)
	}
	active, err := s2.ListRecurringTasks(ctx, ListRecurringOptions{Identity: "alice", IncludePaused: false})
	if err != nil || len(active) != 0 {
		t.Errorf("expected 0 active recurring tasks when paused, got %+v (err=%v)", active, err)
	}
	spawned2, err := s2.TriggerDueRecurringTasks(ctx, wantNext2)
	if err != nil || len(spawned2) != 0 {
		t.Errorf("expected paused task not to trigger, got %d (err=%v)", len(spawned2), err)
	}
}

func TestJSONLStore_DeliverAtAndDeliverDueItems(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	s, err := NewJSONLStore(filepath.Join(t.TempDir(), "qmcp.jsonl"))
	if err != nil {
		t.Fatalf("NewJSONLStore failed: %v", err)
	}

	// Scheduled queue without DeliverAt should fail.
	if _, err := s.UpsertItem(ctx, "alice", Item{
		Title: "Missing deliver_at",
		Queue: QueueScheduled,
	}); err == nil {
		t.Fatalf("expected error for QueueScheduled without DeliverAt")
	}

	future := time.Now().UTC().Add(30 * time.Minute)
	created, err := s.UpsertItem(ctx, "alice", Item{
		Title:     "Delayed Task",
		DeliverAt: future,
		Assignee:  "agy-qmcp",
	})
	if err != nil {
		t.Fatalf("UpsertItem with DeliverAt failed: %v", err)
	}
	if created.Queue != QueueScheduled {
		t.Fatalf("expected QueueScheduled, got %q", created.Queue)
	}

	inbox, err := s.GetQueue(ctx, GetQueueOptions{Identity: "alice", Queue: QueueInbox})
	if err != nil || len(inbox) != 0 {
		t.Fatalf("expected 0 Inbox items before DeliverAt, got %+v (err=%v)", inbox, err)
	}

	// DeliverDueItems before due time -> nothing moved.
	if delivered, err := s.DeliverDueItems(ctx, time.Now().UTC()); err != nil || len(delivered) != 0 {
		t.Fatalf("expected 0 delivered before due time, got %d (err=%v)", len(delivered), err)
	}

	// DeliverDueItems after due time -> moved to Inbox with DeliverAt cleared.
	delivered, err := s.DeliverDueItems(ctx, future.Add(time.Minute))
	if err != nil {
		t.Fatalf("DeliverDueItems failed: %v", err)
	}
	if len(delivered) != 1 || delivered[0].ID != created.ID || delivered[0].Queue != QueueInbox || !delivered[0].DeliverAt.IsZero() {
		t.Fatalf("unexpected delivered items: %+v", delivered)
	}
	sched, err := s.GetQueue(ctx, GetQueueOptions{Identity: "alice", Queue: QueueScheduled})
	if err != nil || len(sched) != 0 {
		t.Fatalf("expected empty Scheduled queue after delivery, got %+v (err=%v)", sched, err)
	}
}
