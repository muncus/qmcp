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
	"bufio"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// Store defines the persistence operations for queues and items.
type Store interface {
	ListQueues(ctx context.Context, identity string) ([]QueueSummary, error)
	GetQueue(ctx context.Context, opts GetQueueOptions) ([]Item, error)
	UpsertItem(ctx context.Context, identity string, item Item) (Item, error)
	AddComment(ctx context.Context, identity, itemID, text string) (Item, error)
	DeliverDueItems(ctx context.Context, now time.Time) ([]Item, error)
	RecurringStore
}

// RecurringStore defines persistence and triggering operations for recurring tasks.
type RecurringStore interface {
	ListRecurringTasks(ctx context.Context, opts ListRecurringOptions) ([]RecurringTask, error)
	UpsertRecurringTask(ctx context.Context, identity string, task RecurringTask) (RecurringTask, error)
	TriggerDueRecurringTasks(ctx context.Context, now time.Time) ([]Item, error)
}

// ChangeNotifier is an optional interface implemented by stores that can push
// notifications when queue/item state changes.
type ChangeNotifier interface {
	Subscribe(ctx context.Context) <-chan struct{}
}

// JSONLStore is an in-memory Store implementation that loads items from a JSONL
// file at startup and atomically flushes the state to disk on every write.
type JSONLStore struct {
	mu            sync.RWMutex
	filePath      string
	recurringPath string
	lastModTime   time.Time
	lastSize      int64
	queues        map[QueueName][]Item
	recurring     map[string]RecurringTask
	now           func() time.Time

	subMu sync.Mutex
	subs  map[chan struct{}]struct{}
}

// NewJSONLStore creates a new JSONLStore backed by filePath.
// If filePath does not exist yet, it starts empty and creates the file on first write.
// If filePath is empty, the store operates purely in-memory.
func NewJSONLStore(filePath string) (*JSONLStore, error) {
	var recurringPath string
	if filePath != "" {
		if base, ok := strings.CutSuffix(filePath, ".jsonl"); ok {
			recurringPath = base + ".recurring.jsonl"
		} else {
			recurringPath = filePath + ".recurring.jsonl"
		}
	}
	s := &JSONLStore{
		filePath:      filePath,
		recurringPath: recurringPath,
		queues:        make(map[QueueName][]Item, len(StandardQueues)),
		recurring:     make(map[string]RecurringTask),
		now:           func() time.Time { return time.Now().UTC() },
		subs:          make(map[chan struct{}]struct{}),
	}
	for _, q := range StandardQueues {
		s.queues[q] = nil
	}
	if filePath != "" {
		if err := s.loadLocked(); err != nil {
			return nil, err
		}
		if err := s.loadRecurringLocked(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// Subscribe returns a channel that receives a signal whenever items change in
// the store (including changes detected on the underlying JSONL file).
func (s *JSONLStore) Subscribe(ctx context.Context) <-chan struct{} {
	ch := make(chan struct{}, 1)
	s.subMu.Lock()
	s.subs[ch] = struct{}{}
	s.subMu.Unlock()

	go func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				s.subMu.Lock()
				delete(s.subs, ch)
				close(ch)
				s.subMu.Unlock()
				return
			case <-ticker.C:
				if s.checkDiskChange() {
					s.notifySubscribers()
				}
			}
		}
	}()

	return ch
}

func (s *JSONLStore) notifySubscribers() {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	for ch := range s.subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (s *JSONLStore) checkDiskChange() bool {
	if s.filePath == "" {
		return false
	}
	info, err := os.Stat(s.filePath)
	if err != nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !info.ModTime().Equal(s.lastModTime) || info.Size() != s.lastSize {
		_ = s.loadLocked()
		return true
	}
	return false
}

func (s *JSONLStore) reloadIfChangedLocked() {
	if s.filePath == "" {
		return
	}
	info, err := os.Stat(s.filePath)
	if err != nil {
		return
	}
	if !info.ModTime().Equal(s.lastModTime) || info.Size() != s.lastSize {
		_ = s.loadLocked()
	}
}

func (s *JSONLStore) loadLocked() error {
	info, err := os.Stat(s.filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("stat store file %q: %w", s.filePath, err)
	}

	f, err := os.Open(s.filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("open store file %q: %w", s.filePath, err)
	}
	defer f.Close()

	for _, q := range StandardQueues {
		s.queues[q] = nil
	}

	scanner := bufio.NewScanner(f)
	// Allow up to 16MB per JSONL line.
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)

	lineNum := 0
	for scanner.Scan() {
		lineNum++
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var item Item
		if err := json.Unmarshal([]byte(line), &item); err != nil {
			return fmt.Errorf("parse %q line %d: %w", s.filePath, lineNum, err)
		}
		if item.ID == "" {
			return fmt.Errorf("parse %q line %d: item missing id", s.filePath, lineNum)
		}
		if item.Queue == "" {
			item.Queue = QueueInbox
		}
		if item.Status == "" {
			item.Status = StatusOpen
		}
		if oldQueue, _, ok := s.findByIDLocked(item.ID); ok {
			s.removeFromQueueLocked(oldQueue, item.ID)
		}
		s.queues[item.Queue] = append(s.queues[item.Queue], item.Clone())
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("scan store file %q: %w", s.filePath, err)
	}

	// Sort each queue by Position ascending (tie-breaking by UpdatedAt, then ID) and normalize 1-indexed positions.
	for q, list := range s.queues {
		SortItemsByPosition(list)
		for i := range list {
			list[i].Position = i + 1
		}
		s.queues[q] = list
	}

	s.lastModTime = info.ModTime()
	s.lastSize = info.Size()
	return nil
}

func (s *JSONLStore) flushLocked() error {
	if s.filePath == "" {
		return nil
	}
	err := writeJSONLAtomically(s.filePath, func(enc *json.Encoder) error {
		for _, q := range StandardQueues {
			for _, it := range s.queues[q] {
				if err := enc.Encode(it); err != nil {
					return fmt.Errorf("encode item %q: %w", it.ID, err)
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if info, err := os.Stat(s.filePath); err == nil {
		s.lastModTime = info.ModTime()
		s.lastSize = info.Size()
	}
	return nil
}

func (s *JSONLStore) loadRecurringLocked() error {
	if s.recurringPath == "" {
		return nil
	}
	f, err := os.Open(s.recurringPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("open recurring file %q: %w", s.recurringPath, err)
	}
	defer f.Close()

	loaded := make(map[string]RecurringTask)
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var rt RecurringTask
		if err := json.Unmarshal([]byte(line), &rt); err != nil {
			return fmt.Errorf("parse %q line %d: %w", s.recurringPath, lineNum, err)
		}
		if rt.ID == "" {
			return fmt.Errorf("parse %q line %d: recurring task missing id", s.recurringPath, lineNum)
		}
		loaded[rt.ID] = rt.Clone()
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("scan recurring file %q: %w", s.recurringPath, err)
	}
	s.recurring = loaded
	return nil
}

func (s *JSONLStore) flushRecurringLocked() error {
	if s.recurringPath == "" {
		return nil
	}
	return writeJSONLAtomically(s.recurringPath, func(enc *json.Encoder) error {
		ids := make([]string, 0, len(s.recurring))
		for id := range s.recurring {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		for _, id := range ids {
			if err := enc.Encode(s.recurring[id]); err != nil {
				return fmt.Errorf("encode recurring task %q: %w", id, err)
			}
		}
		return nil
	})
}

func writeJSONLAtomically(path string, encodeFn func(*json.Encoder) error) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create store directory %q: %w", dir, err)
	}

	tmp, err := os.CreateTemp(dir, ".qmcp-*.jsonl.tmp")
	if err != nil {
		return fmt.Errorf("create temp store file: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()

	bw := bufio.NewWriter(tmp)
	enc := json.NewEncoder(bw)
	enc.SetEscapeHTML(false)

	if err := encodeFn(enc); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("flush store buffer: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync temp store file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp store file: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("rename temp store file to %q: %w", path, err)
	}
	cleanup = false
	return nil
}

// ListQueues returns summaries for all standard queues.
func (s *JSONLStore) ListQueues(_ context.Context, identity string) ([]QueueSummary, error) {
	identity = strings.TrimSpace(identity)
	if identity == "" {
		return nil, errors.New("identity is required")
	}

	s.mu.Lock()
	s.reloadIfChangedLocked()
	defer s.mu.Unlock()

	summaries := make([]QueueSummary, 0, len(StandardQueues))
	for _, q := range StandardQueues {
		list := s.queues[q]
		callerCount := 0
		for _, it := range list {
			if it.Owner == identity || it.Assignee == identity {
				callerCount++
			}
		}
		summaries = append(summaries, QueueSummary{
			Name:        q,
			TotalCount:  len(list),
			CallerCount: callerCount,
		})
	}
	return summaries, nil
}

// GetQueue returns items in a queue matching the specified filters, ordered by position ascending.
func (s *JSONLStore) GetQueue(_ context.Context, opts GetQueueOptions) ([]Item, error) {
	opts, allOwners, err := ValidateGetQueueOptions(opts)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	s.reloadIfChangedLocked()
	defer s.mu.Unlock()

	return FilterAndPaginateItems(s.queues[opts.Queue], opts, allOwners), nil
}

// UpsertItem creates a new item if item.ID is empty, or replaces an existing item if item.ID is set.
func (s *JSONLStore) UpsertItem(_ context.Context, identity string, item Item) (Item, error) {
	rawComments := item.Comments
	identity, item, err := ValidateUpsertInput(identity, item)
	if err != nil {
		return Item{}, err
	}

	s.mu.Lock()
	s.reloadIfChangedLocked()

	item.UpdatedAt = s.now()
	stored := item.Clone()
	stored.Comments = NormalizeComments(stored.Comments, identity, item.UpdatedAt)

	if stored.ID == "" {
		stored = ApplyInsertDefaults(identity, stored)
		id, err := s.generateUniqueIDLocked()
		if err != nil {
			s.mu.Unlock()
			return Item{}, err
		}
		stored.ID = id
		prevQueue := slices.Clone(s.queues[stored.Queue])
		stored = s.insertIntoQueueLocked(stored.Queue, stored, stored.Position)
		if err := s.flushLocked(); err != nil {
			s.queues[stored.Queue] = prevQueue
			s.mu.Unlock()
			return Item{}, err
		}
		res := stored.Clone()
		s.mu.Unlock()
		s.notifySubscribers()
		return res, nil
	}

	oldQueue, oldIdx, ok := s.findByIDLocked(stored.ID)
	if !ok {
		s.mu.Unlock()
		return Item{}, fmt.Errorf("item %q not found", stored.ID)
	}
	stored = MergeExistingOnUpdate(identity, stored, s.queues[oldQueue][oldIdx], rawComments)
	oldPos := oldIdx + 1

	targetPos := stored.Position
	if stored.Queue == oldQueue && targetPos <= 0 {
		targetPos = oldPos
	}

	prevOldQueue := slices.Clone(s.queues[oldQueue])
	prevNewQueue := slices.Clone(s.queues[stored.Queue])

	s.removeFromQueueLocked(oldQueue, stored.ID)
	stored = s.insertIntoQueueLocked(stored.Queue, stored, targetPos)

	if err := s.flushLocked(); err != nil {
		s.queues[oldQueue] = prevOldQueue
		s.queues[stored.Queue] = prevNewQueue
		s.mu.Unlock()
		return Item{}, err
	}
	res := stored.Clone()
	s.mu.Unlock()
	s.notifySubscribers()
	return res, nil
}

// ListRecurringTasks returns recurring tasks matching opts.
func (s *JSONLStore) ListRecurringTasks(_ context.Context, opts ListRecurringOptions) ([]RecurringTask, error) {
	s.mu.RLock()
	tasks := make([]RecurringTask, 0, len(s.recurring))
	for _, rt := range s.recurring {
		tasks = append(tasks, rt)
	}
	s.mu.RUnlock()
	return FilterRecurringTasks(tasks, opts)
}

// UpsertRecurringTask creates a new recurring task or updates an existing one.
func (s *JSONLStore) UpsertRecurringTask(_ context.Context, identity string, task RecurringTask) (RecurringTask, error) {
	identity, task, err := ValidateRecurringInput(identity, task)
	if err != nil {
		return RecurringTask{}, err
	}

	s.mu.Lock()
	now := s.now()
	var existingPtr *RecurringTask
	if task.ID != "" {
		existing, ok := s.recurring[task.ID]
		if !ok {
			s.mu.Unlock()
			return RecurringTask{}, fmt.Errorf("recurring task %q not found", task.ID)
		}
		existingPtr = &existing
	}
	stored, err := PrepareRecurringUpsert(identity, task, existingPtr, now)
	if err != nil {
		s.mu.Unlock()
		return RecurringTask{}, err
	}
	if stored.ID == "" {
		id, err := s.generateUniqueRecurringIDLocked()
		if err != nil {
			s.mu.Unlock()
			return RecurringTask{}, err
		}
		stored.ID = id
	}
	prev, hadPrev := s.recurring[stored.ID]
	s.recurring[stored.ID] = stored.Clone()
	if err := s.flushRecurringLocked(); err != nil {
		if hadPrev {
			s.recurring[stored.ID] = prev
		} else {
			delete(s.recurring, stored.ID)
		}
		s.mu.Unlock()
		return RecurringTask{}, err
	}
	res := stored.Clone()
	s.mu.Unlock()
	s.notifySubscribers()
	return res, nil
}

// TriggerDueRecurringTasks spawns Inbox items for all non-paused recurring tasks
// whose NextRunAt <= now and advances their NextRunAt.
func (s *JSONLStore) TriggerDueRecurringTasks(_ context.Context, now time.Time) ([]Item, error) {
	now = now.UTC()
	s.mu.Lock()
	s.reloadIfChangedLocked()

	var dueIDs []string
	for id, rt := range s.recurring {
		if !rt.Paused && !rt.NextRunAt.After(now) {
			dueIDs = append(dueIDs, id)
		}
	}
	if len(dueIDs) == 0 {
		s.mu.Unlock()
		return nil, nil
	}
	slices.Sort(dueIDs)

	prevInbox := slices.Clone(s.queues[QueueInbox])
	prevRecurring := maps.Clone(s.recurring)

	spawned := make([]Item, 0, len(dueIDs))
	for _, id := range dueIDs {
		rt := s.recurring[id]
		next, err := NextRunTime(rt.Schedule, now)
		if err != nil {
			s.queues[QueueInbox] = prevInbox
			s.recurring = prevRecurring
			s.mu.Unlock()
			return nil, fmt.Errorf("compute next run for recurring task %q: %w", id, err)
		}
		itemID, err := s.generateUniqueIDLocked()
		if err != nil {
			s.queues[QueueInbox] = prevInbox
			s.recurring = prevRecurring
			s.mu.Unlock()
			return nil, err
		}
		item := BuildTriggeredInboxItem(rt, now)
		item.ID = itemID
		placed := s.insertIntoQueueLocked(QueueInbox, item, 0)
		spawned = append(spawned, placed.Clone())

		rt.LastRunAt = now
		rt.NextRunAt = next
		rt.UpdatedAt = now
		s.recurring[id] = rt
	}

	if err := s.flushLocked(); err != nil {
		s.queues[QueueInbox] = prevInbox
		s.recurring = prevRecurring
		s.mu.Unlock()
		return nil, err
	}
	if err := s.flushRecurringLocked(); err != nil {
		s.queues[QueueInbox] = prevInbox
		s.recurring = prevRecurring
		_ = s.flushLocked()
		s.mu.Unlock()
		return nil, err
	}
	s.mu.Unlock()
	s.notifySubscribers()
	return spawned, nil
}

// DeliverDueItems moves non-terminal items in Scheduled whose DeliverAt <= now
// into Inbox and clears their DeliverAt timestamp.
func (s *JSONLStore) DeliverDueItems(_ context.Context, now time.Time) ([]Item, error) {
	now = now.UTC()
	s.mu.Lock()
	s.reloadIfChangedLocked()

	scheduled := s.queues[QueueScheduled]
	var remaining []Item
	var due []Item
	for _, it := range scheduled {
		if !IsTerminalStatus(it.Status) && !it.DeliverAt.IsZero() && !it.DeliverAt.After(now) {
			due = append(due, it)
		} else {
			remaining = append(remaining, it)
		}
	}
	if len(due) == 0 {
		s.mu.Unlock()
		return nil, nil
	}

	slices.SortFunc(due, func(a, b Item) int {
		if c := a.DeliverAt.Compare(b.DeliverAt); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Position, b.Position); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})

	prevScheduled := slices.Clone(scheduled)
	prevInbox := slices.Clone(s.queues[QueueInbox])

	for i := range remaining {
		remaining[i].Position = i + 1
	}
	s.queues[QueueScheduled] = remaining

	delivered := make([]Item, 0, len(due))
	for _, it := range due {
		it.Queue = QueueInbox
		it.DeliverAt = time.Time{}
		it.UpdatedAt = now
		placed := s.insertIntoQueueLocked(QueueInbox, it, 0)
		delivered = append(delivered, placed.Clone())
	}

	if err := s.flushLocked(); err != nil {
		s.queues[QueueScheduled] = prevScheduled
		s.queues[QueueInbox] = prevInbox
		s.mu.Unlock()
		return nil, err
	}
	s.mu.Unlock()
	s.notifySubscribers()
	return delivered, nil
}

func (s *JSONLStore) generateUniqueRecurringIDLocked() (string, error) {
	for range 10 {
		id, err := GenerateRandomID()
		if err != nil {
			return "", err
		}
		if _, exists := s.recurring[id]; !exists {
			return id, nil
		}
	}
	return "", errors.New("failed to generate unique recurring task id")
}

// AddComment appends a new comment to an existing item's comment thread.
func (s *JSONLStore) AddComment(_ context.Context, identity, itemID, text string) (Item, error) {
	identity, itemID, text, err := ValidateAddCommentInput(identity, itemID, text)
	if err != nil {
		return Item{}, err
	}

	s.mu.Lock()
	s.reloadIfChangedLocked()

	q, idx, ok := s.findByIDLocked(itemID)
	if !ok {
		s.mu.Unlock()
		return Item{}, fmt.Errorf("item %q not found", itemID)
	}

	prevQueue := slices.Clone(s.queues[q])
	updated := AppendCommentToItem(s.queues[q][idx], identity, text, s.now())
	s.queues[q][idx] = updated

	if err := s.flushLocked(); err != nil {
		s.queues[q] = prevQueue
		s.mu.Unlock()
		return Item{}, err
	}
	res := updated.Clone()
	s.mu.Unlock()
	s.notifySubscribers()
	return res, nil
}

// ValidateGetQueueOptions normalizes and validates GetQueueOptions.
func ValidateGetQueueOptions(opts GetQueueOptions) (GetQueueOptions, bool, error) {
	opts.Identity = strings.TrimSpace(opts.Identity)
	if opts.Identity == "" {
		return opts, false, errors.New("identity is required")
	}
	if err := ValidateQueue(opts.Queue); err != nil {
		return opts, false, err
	}
	if opts.Status != "" {
		if err := ValidateStatus(opts.Status); err != nil {
			return opts, false, err
		}
	}
	if opts.Offset < 0 {
		return opts, false, errors.New("offset must be non-negative")
	}
	if opts.Limit < 0 {
		return opts, false, errors.New("limit must be non-negative")
	}
	opts.Owner = strings.TrimSpace(opts.Owner)
	opts.Assignee = strings.TrimSpace(opts.Assignee)
	allOwners := opts.AllOwners || opts.Owner == "*"
	return opts, allOwners, nil
}

// FilterAndPaginateItems filters items by GetQueueOptions and applies offset/limit pagination.
func FilterAndPaginateItems(list []Item, opts GetQueueOptions, allOwners bool) []Item {
	matched := make([]Item, 0, len(list))
	for _, it := range list {
		if !matchesIdentityFilters(it, opts.Identity, opts.Owner, opts.Assignee, allOwners) {
			continue
		}
		if opts.Status != "" && it.Status != opts.Status {
			continue
		}
		matched = append(matched, it.Clone())
	}
	if opts.Offset >= len(matched) {
		return []Item{}
	}
	matched = matched[opts.Offset:]
	if opts.Limit > 0 && opts.Limit < len(matched) {
		matched = matched[:opts.Limit]
	}
	return matched
}

// ValidateUpsertInput normalizes and validates identity and item fields for an upsert.
func ValidateUpsertInput(identity string, item Item) (string, Item, error) {
	identity = strings.TrimSpace(identity)
	if identity == "" {
		return "", Item{}, errors.New("identity is required")
	}
	if strings.TrimSpace(item.Title) == "" {
		return "", Item{}, errors.New("title is required")
	}
	item.ID = strings.TrimSpace(item.ID)
	if item.Status == "" {
		item.Status = StatusOpen
	} else if err := ValidateStatus(item.Status); err != nil {
		return "", Item{}, err
	}
	if !item.DeliverAt.IsZero() {
		item.DeliverAt = item.DeliverAt.UTC()
	}
	now := time.Now().UTC()
	if item.Queue == "" {
		if !item.DeliverAt.IsZero() && item.DeliverAt.After(now) {
			item.Queue = QueueScheduled
		} else {
			item.Queue = QueueInbox
		}
	} else if err := ValidateQueue(item.Queue); err != nil {
		return "", Item{}, err
	}
	if IsTerminalStatus(item.Status) {
		item.Queue = QueueArchive
		item.DeliverAt = time.Time{}
	} else if !item.DeliverAt.IsZero() {
		if item.DeliverAt.After(now) && item.Queue == QueueInbox {
			item.Queue = QueueScheduled
		} else if !item.DeliverAt.After(now) && item.Queue == QueueScheduled {
			item.Queue = QueueInbox
			item.DeliverAt = time.Time{}
		} else if item.Queue != QueueScheduled {
			item.DeliverAt = time.Time{}
		}
	} else if item.Queue == QueueScheduled {
		return "", Item{}, errors.New("deliver_at is required for Scheduled queue")
	}
	item.Owner = strings.TrimSpace(item.Owner)
	item.Assignee = strings.TrimSpace(item.Assignee)
	return identity, item, nil
}

// ApplyInsertDefaults populates default owner and assignee fields for a newly inserted item.
func ApplyInsertDefaults(identity string, stored Item) Item {
	if stored.Owner == "" {
		stored.Owner = identity
	}
	if stored.Status == StatusInProgress && stored.Assignee == "" {
		stored.Assignee = identity
	}
	return stored
}

// MergeExistingOnUpdate preserves owner, assignee, and comments when omitted on update.
func MergeExistingOnUpdate(identity string, stored, existing Item, rawComments []Comment) Item {
	if stored.Owner == "" {
		stored.Owner = existing.Owner
		if stored.Owner == "" {
			stored.Owner = identity
		}
	}
	if stored.Assignee == "" && stored.Status == StatusInProgress {
		if existing.Assignee != "" {
			stored.Assignee = existing.Assignee
		} else {
			stored.Assignee = identity
		}
	}
	if rawComments == nil && len(existing.Comments) > 0 {
		stored.Comments = slices.Clone(existing.Comments)
	}
	return stored
}

// ValidateAddCommentInput normalizes and validates inputs for adding a comment.
func ValidateAddCommentInput(identity, itemID, text string) (string, string, string, error) {
	identity = strings.TrimSpace(identity)
	if identity == "" {
		return "", "", "", errors.New("identity is required")
	}
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return "", "", "", errors.New("item id is required")
	}
	text = strings.TrimSpace(text)
	if text == "" {
		return "", "", "", errors.New("comment text is required")
	}
	return identity, itemID, text, nil
}

// AppendCommentToItem returns a cloned item with the new comment appended.
func AppendCommentToItem(it Item, author, text string, now time.Time) Item {
	updated := it.Clone()
	updated.Comments = append(updated.Comments, Comment{
		Author:    author,
		Text:      text,
		CreatedAt: now,
	})
	updated.UpdatedAt = now
	return updated
}

func matchesIdentityFilters(it Item, identity, ownerFilter, assigneeFilter string, allOwners bool) bool {
	if allOwners {
		if assigneeFilter != "" && it.Assignee != assigneeFilter {
			return false
		}
		return true
	}
	if ownerFilter != "" || assigneeFilter != "" {
		if ownerFilter != "" && it.Owner != ownerFilter {
			return false
		}
		if assigneeFilter != "" && it.Assignee != assigneeFilter {
			return false
		}
		return true
	}
	return it.Owner == identity || it.Assignee == identity
}

// NormalizeComments trims and fills defaults for a slice of comments.
func NormalizeComments(comments []Comment, defaultAuthor string, now time.Time) []Comment {
	if len(comments) == 0 {
		return nil
	}
	out := make([]Comment, 0, len(comments))
	for _, c := range comments {
		txt := strings.TrimSpace(c.Text)
		if txt == "" {
			continue
		}
		author := strings.TrimSpace(c.Author)
		if author == "" {
			author = defaultAuthor
		}
		ts := c.CreatedAt
		if ts.IsZero() {
			ts = now
		}
		out = append(out, Comment{
			Author:    author,
			Text:      txt,
			CreatedAt: ts,
		})
	}
	return out
}

func (s *JSONLStore) findByIDLocked(id string) (QueueName, int, bool) {
	for _, q := range StandardQueues {
		list := s.queues[q]
		idx := slices.IndexFunc(list, func(it Item) bool { return it.ID == id })
		if idx != -1 {
			return q, idx, true
		}
	}
	return "", -1, false
}

// insertIntoQueueLocked inserts item into queue q at 1-indexed pos (<= 0 means append),
// renumbers all items in q to 1..len, and returns the stored Item with its assigned Position.
func (s *JSONLStore) insertIntoQueueLocked(q QueueName, item Item, pos int) Item {
	item.Queue = q
	var placed Item
	s.queues[q], placed = InsertAndRenumberItems(s.queues[q], item, pos)
	return placed
}

func (s *JSONLStore) removeFromQueueLocked(q QueueName, id string) {
	list := s.queues[q]
	idx := slices.IndexFunc(list, func(it Item) bool { return it.ID == id })
	if idx == -1 {
		return
	}
	list = slices.Delete(list, idx, idx+1)
	for i := range list {
		list[i].Position = i + 1
	}
	s.queues[q] = list
}

func (s *JSONLStore) generateUniqueIDLocked() (string, error) {
	for range 10 {
		id, err := GenerateRandomID()
		if err != nil {
			return "", err
		}
		if _, _, exists := s.findByIDLocked(id); !exists {
			return id, nil
		}
	}
	return "", errors.New("failed to generate unique item id")
}

// GenerateRandomID returns a random 16-character hex ID.
func GenerateRandomID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate random id: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// SortItemsByPosition sorts items by Position ascending, tie-breaking by UpdatedAt then ID.
func SortItemsByPosition(list []Item) {
	slices.SortFunc(list, func(a, b Item) int {
		if a.Position != b.Position {
			return a.Position - b.Position
		}
		if !a.UpdatedAt.Equal(b.UpdatedAt) {
			if a.UpdatedAt.Before(b.UpdatedAt) {
				return -1
			}
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
}

// InsertAndRenumberItems inserts item at 1-indexed pos (<= 0 appends) and renumbers positions 1..len.
func InsertAndRenumberItems(list []Item, item Item, pos int) ([]Item, Item) {
	idx := len(list)
	if pos > 0 && pos-1 < len(list) {
		idx = pos - 1
	}
	list = slices.Insert(list, idx, item)
	for i := range list {
		list[i].Position = i + 1
	}
	return list, list[idx]
}
