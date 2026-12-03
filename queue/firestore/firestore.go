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

package firestore

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"cloud.google.com/go/firestore"
	"github.com/muncus/qmcp/queue"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const DefaultFirestoreCollection = "qmcp_items"

type firestoreCommentDoc struct {
	Author    string    `firestore:"author"`
	Text      string    `firestore:"text"`
	CreatedAt time.Time `firestore:"created_at"`
}

type firestoreItemDoc struct {
	ID        string                `firestore:"id"`
	Title     string                `firestore:"title"`
	Status    string                `firestore:"status"`
	Queue     string                `firestore:"queue"`
	Position  int                   `firestore:"position"`
	Text      string                `firestore:"text,omitempty"`
	Comments  []firestoreCommentDoc `firestore:"comments,omitempty"`
	Data      map[string]any        `firestore:"data,omitempty"`
	Links     []string              `firestore:"links,omitempty"`
	Owner     string                `firestore:"owner"`
	Assignee  string                `firestore:"assignee,omitempty"`
	DeliverAt time.Time             `firestore:"deliver_at,omitempty"`
	UpdatedAt time.Time             `firestore:"updated_at"`
}

func toFirestoreDoc(it queue.Item) firestoreItemDoc {
	var comments []firestoreCommentDoc
	if len(it.Comments) > 0 {
		comments = make([]firestoreCommentDoc, len(it.Comments))
		for i, c := range it.Comments {
			comments[i] = firestoreCommentDoc{
				Author:    c.Author,
				Text:      c.Text,
				CreatedAt: c.CreatedAt,
			}
		}
	}
	return firestoreItemDoc{
		ID:        it.ID,
		Title:     it.Title,
		Status:    string(it.Status),
		Queue:     string(it.Queue),
		Position:  it.Position,
		Text:      it.Text,
		Comments:  comments,
		Data:      maps.Clone(it.Data),
		Links:     slices.Clone(it.Links),
		Owner:     it.Owner,
		Assignee:  it.Assignee,
		DeliverAt: it.DeliverAt,
		UpdatedAt: it.UpdatedAt,
	}
}

func (d firestoreItemDoc) toItem() queue.Item {
	q := queue.QueueName(d.Queue)
	if q == "" {
		q = queue.QueueInbox
	}
	st := queue.Status(d.Status)
	if st == "" {
		st = queue.StatusOpen
	}
	var comments []queue.Comment
	if len(d.Comments) > 0 {
		comments = make([]queue.Comment, len(d.Comments))
		for i, c := range d.Comments {
			comments[i] = queue.Comment{
				Author:    c.Author,
				Text:      c.Text,
				CreatedAt: c.CreatedAt,
			}
		}
	}
	return queue.Item{
		ID:        d.ID,
		Title:     d.Title,
		Status:    st,
		Queue:     q,
		Position:  d.Position,
		Text:      d.Text,
		Comments:  comments,
		Data:      maps.Clone(d.Data),
		Links:     slices.Clone(d.Links),
		Owner:     d.Owner,
		Assignee:  d.Assignee,
		DeliverAt: d.DeliverAt,
		UpdatedAt: d.UpdatedAt,
	}
}

// FirestoreStore is a Store implementation backed by Google Cloud Firestore.
type FirestoreStore struct {
	client     *firestore.Client
	collection string
	now        func() time.Time
}

// NewFirestoreStore creates a new FirestoreStore connected to projectID.
// If collection is empty, DefaultFirestoreCollection ("qmcp_items") is used.
func NewFirestoreStore(ctx context.Context, projectID, collection string, opts ...option.ClientOption) (*FirestoreStore, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return nil, errors.New("firestore project ID is required")
	}
	client, err := firestore.NewClient(ctx, projectID, opts...)
	if err != nil {
		return nil, fmt.Errorf("create firestore client: %w", err)
	}
	return NewFirestoreStoreWithClient(client, collection), nil
}

// NewFirestoreStoreWithClient creates a FirestoreStore using an existing firestore.Client.
func NewFirestoreStoreWithClient(client *firestore.Client, collection string) *FirestoreStore {
	collection = strings.TrimSpace(collection)
	if collection == "" {
		collection = DefaultFirestoreCollection
	}
	return &FirestoreStore{
		client:     client,
		collection: collection,
		now:        func() time.Time { return time.Now().UTC() },
	}
}

// Close closes the underlying Firestore client.
func (s *FirestoreStore) Close() error {
	if s.client == nil {
		return nil
	}
	return s.client.Close()
}

func (s *FirestoreStore) col() *firestore.CollectionRef {
	return s.client.Collection(s.collection)
}

func (s *FirestoreStore) recurringCol() *firestore.CollectionRef {
	return s.client.Collection(s.collection + "_recurring")
}

type firestoreRecurringDoc struct {
	ID        string         `firestore:"id"`
	Title     string         `firestore:"title"`
	Text      string         `firestore:"text,omitempty"`
	Data      map[string]any `firestore:"data,omitempty"`
	Links     []string       `firestore:"links,omitempty"`
	Owner     string         `firestore:"owner"`
	Assignee  string         `firestore:"assignee,omitempty"`
	Schedule  string         `firestore:"schedule"`
	Paused    bool           `firestore:"paused"`
	NextRunAt time.Time      `firestore:"next_run_at"`
	LastRunAt time.Time      `firestore:"last_run_at,omitempty"`
	UpdatedAt time.Time      `firestore:"updated_at"`
}

func toFirestoreRecurringDoc(rt queue.RecurringTask) firestoreRecurringDoc {
	return firestoreRecurringDoc{
		ID:        rt.ID,
		Title:     rt.Title,
		Text:      rt.Text,
		Data:      maps.Clone(rt.Data),
		Links:     slices.Clone(rt.Links),
		Owner:     rt.Owner,
		Assignee:  rt.Assignee,
		Schedule:  rt.Schedule,
		Paused:    rt.Paused,
		NextRunAt: rt.NextRunAt,
		LastRunAt: rt.LastRunAt,
		UpdatedAt: rt.UpdatedAt,
	}
}

func (d firestoreRecurringDoc) toRecurringTask() queue.RecurringTask {
	return queue.RecurringTask{
		ID:        d.ID,
		Title:     d.Title,
		Text:      d.Text,
		Data:      maps.Clone(d.Data),
		Links:     slices.Clone(d.Links),
		Owner:     d.Owner,
		Assignee:  d.Assignee,
		Schedule:  d.Schedule,
		Paused:    d.Paused,
		NextRunAt: d.NextRunAt,
		LastRunAt: d.LastRunAt,
		UpdatedAt: d.UpdatedAt,
	}
}

// Subscribe listens to real-time Firestore collection snapshots and emits a
// notification whenever documents in the collection change.
func (s *FirestoreStore) Subscribe(ctx context.Context) <-chan struct{} {
	ch := make(chan struct{}, 1)
	go func() {
		defer close(ch)
		it := s.col().Snapshots(ctx)
		defer it.Stop()
		first := true
		for {
			_, err := it.Next()
			if err != nil {
				return
			}
			if first {
				first = false
				continue
			}
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	}()
	return ch
}

// ListQueues returns summaries for all standard queues.
func (s *FirestoreStore) ListQueues(ctx context.Context, identity string) ([]queue.QueueSummary, error) {
	identity = strings.TrimSpace(identity)
	if identity == "" {
		return nil, errors.New("identity is required")
	}

	totals := make(map[queue.QueueName]int, len(queue.StandardQueues))
	callers := make(map[queue.QueueName]int, len(queue.StandardQueues))

	iter := s.col().Documents(ctx)
	defer iter.Stop()
	for {
		doc, err := iter.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("iterate firestore documents: %w", err)
		}
		var d firestoreItemDoc
		if err := doc.DataTo(&d); err != nil {
			return nil, fmt.Errorf("decode document %q: %w", doc.Ref.ID, err)
		}
		it := d.toItem()
		totals[it.Queue]++
		if it.Owner == identity || it.Assignee == identity {
			callers[it.Queue]++
		}
	}

	summaries := make([]queue.QueueSummary, 0, len(queue.StandardQueues))
	for _, q := range queue.StandardQueues {
		summaries = append(summaries, queue.QueueSummary{
			Name:        q,
			TotalCount:  totals[q],
			CallerCount: callers[q],
		})
	}
	return summaries, nil
}

// GetQueue returns items in a queue matching the specified filters, ordered by 1-indexed position ascending.
func (s *FirestoreStore) GetQueue(ctx context.Context, opts queue.GetQueueOptions) ([]queue.Item, error) {
	opts, allOwners, err := queue.ValidateGetQueueOptions(opts)
	if err != nil {
		return nil, err
	}

	items, err := s.queryQueueItems(ctx, nil, opts.Queue)
	if err != nil {
		return nil, err
	}

	return queue.FilterAndPaginateItems(items, opts, allOwners), nil
}

// UpsertItem creates a new item if item.ID is empty, or replaces an existing item if item.ID is set.
func (s *FirestoreStore) UpsertItem(ctx context.Context, identity string, item queue.Item) (queue.Item, error) {
	rawComments := item.Comments
	identity, item, err := queue.ValidateUpsertInput(identity, item)
	if err != nil {
		return queue.Item{}, err
	}
	item.UpdatedAt = s.now()

	var result queue.Item
	err = s.client.RunTransaction(ctx, func(ctx context.Context, tx *firestore.Transaction) error {
		stored := item.Clone()
		stored.Comments = queue.NormalizeComments(stored.Comments, identity, item.UpdatedAt)

		if stored.ID == "" {
			stored = queue.ApplyInsertDefaults(identity, stored)
			id, err := queue.GenerateRandomID()
			if err != nil {
				return err
			}
			stored.ID = id

			queueItems, err := s.queryQueueItems(ctx, tx, stored.Queue)
			if err != nil {
				return err
			}
			queueItems, stored = queue.InsertAndRenumberItems(queueItems, stored, stored.Position)
			for _, it := range queueItems {
				if err := tx.Set(s.col().Doc(it.ID), toFirestoreDoc(it)); err != nil {
					return err
				}
			}
			result = stored
			return nil
		}

		docSnap, err := tx.Get(s.col().Doc(stored.ID))
		if err != nil {
			if status.Code(err) == codes.NotFound {
				return fmt.Errorf("item %q not found", stored.ID)
			}
			return err
		}
		var existingDoc firestoreItemDoc
		if err := docSnap.DataTo(&existingDoc); err != nil {
			return fmt.Errorf("decode existing item %q: %w", stored.ID, err)
		}
		existing := existingDoc.toItem()
		stored = queue.MergeExistingOnUpdate(identity, stored, existing, rawComments)
		oldQueue := existing.Queue

		oldItems, err := s.queryQueueItems(ctx, tx, oldQueue)
		if err != nil {
			return err
		}
		oldIdx := slices.IndexFunc(oldItems, func(it queue.Item) bool { return it.ID == stored.ID })
		oldPos := existing.Position
		if oldIdx != -1 {
			oldPos = oldIdx + 1
			oldItems = slices.Delete(oldItems, oldIdx, oldIdx+1)
		}

		targetPos := stored.Position
		if stored.Queue == oldQueue && targetPos <= 0 {
			targetPos = oldPos
		}

		if stored.Queue == oldQueue {
			updatedQueue, placed := queue.InsertAndRenumberItems(oldItems, stored, targetPos)
			for _, it := range updatedQueue {
				if err := tx.Set(s.col().Doc(it.ID), toFirestoreDoc(it)); err != nil {
					return err
				}
			}
			result = placed
			return nil
		}

		// Moving across queues: renumber both oldQueue and targetQueue.
		for i := range oldItems {
			oldItems[i].Position = i + 1
		}
		newQueueItems, err := s.queryQueueItems(ctx, tx, stored.Queue)
		if err != nil {
			return err
		}
		newQueueItems = slices.DeleteFunc(newQueueItems, func(it queue.Item) bool { return it.ID == stored.ID })
		newQueueItems, stored = queue.InsertAndRenumberItems(newQueueItems, stored, targetPos)

		for _, it := range oldItems {
			if err := tx.Set(s.col().Doc(it.ID), toFirestoreDoc(it)); err != nil {
				return err
			}
		}
		for _, it := range newQueueItems {
			if err := tx.Set(s.col().Doc(it.ID), toFirestoreDoc(it)); err != nil {
				return err
			}
		}
		result = stored
		return nil
	})
	if err != nil {
		return queue.Item{}, err
	}
	return result.Clone(), nil
}

// AddComment appends a new comment to an existing item's comment thread in Firestore.
func (s *FirestoreStore) AddComment(ctx context.Context, identity, itemID, text string) (queue.Item, error) {
	identity, itemID, text, err := queue.ValidateAddCommentInput(identity, itemID, text)
	if err != nil {
		return queue.Item{}, err
	}

	var result queue.Item
	err = s.client.RunTransaction(ctx, func(_ context.Context, tx *firestore.Transaction) error {
		docRef := s.col().Doc(itemID)
		docSnap, err := tx.Get(docRef)
		if err != nil {
			if status.Code(err) == codes.NotFound {
				return fmt.Errorf("item %q not found", itemID)
			}
			return err
		}
		var existingDoc firestoreItemDoc
		if err := docSnap.DataTo(&existingDoc); err != nil {
			return fmt.Errorf("decode existing item %q: %w", itemID, err)
		}
		if existingDoc.ID == "" {
			existingDoc.ID = docRef.ID
		}
		updated := queue.AppendCommentToItem(existingDoc.toItem(), identity, text, s.now())
		if err := tx.Set(docRef, toFirestoreDoc(updated)); err != nil {
			return err
		}
		result = updated
		return nil
	})
	if err != nil {
		return queue.Item{}, err
	}
	return result.Clone(), nil
}

// ListRecurringTasks returns recurring tasks matching opts from Firestore.
func (s *FirestoreStore) ListRecurringTasks(ctx context.Context, opts queue.ListRecurringOptions) ([]queue.RecurringTask, error) {
	if strings.TrimSpace(opts.Identity) == "" {
		return nil, errors.New("identity is required")
	}
	iter := s.recurringCol().Documents(ctx)
	defer iter.Stop()

	var tasks []queue.RecurringTask
	for {
		doc, err := iter.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("iterate recurring tasks: %w", err)
		}
		var d firestoreRecurringDoc
		if err := doc.DataTo(&d); err != nil {
			return nil, fmt.Errorf("decode recurring task %q: %w", doc.Ref.ID, err)
		}
		if d.ID == "" {
			d.ID = doc.Ref.ID
		}
		tasks = append(tasks, d.toRecurringTask())
	}
	return queue.FilterRecurringTasks(tasks, opts)
}

// UpsertRecurringTask creates a new recurring task or updates an existing one in Firestore.
func (s *FirestoreStore) UpsertRecurringTask(ctx context.Context, identity string, task queue.RecurringTask) (queue.RecurringTask, error) {
	identity, task, err := queue.ValidateRecurringInput(identity, task)
	if err != nil {
		return queue.RecurringTask{}, err
	}
	now := s.now()

	var result queue.RecurringTask
	err = s.client.RunTransaction(ctx, func(_ context.Context, tx *firestore.Transaction) error {
		var existingPtr *queue.RecurringTask
		if task.ID != "" {
			snap, err := tx.Get(s.recurringCol().Doc(task.ID))
			if err != nil {
				if status.Code(err) == codes.NotFound {
					return fmt.Errorf("recurring task %q not found", task.ID)
				}
				return err
			}
			var d firestoreRecurringDoc
			if err := snap.DataTo(&d); err != nil {
				return fmt.Errorf("decode recurring task %q: %w", task.ID, err)
			}
			ex := d.toRecurringTask()
			existingPtr = &ex
		}
		stored, err := queue.PrepareRecurringUpsert(identity, task, existingPtr, now)
		if err != nil {
			return err
		}
		if stored.ID == "" {
			id, err := queue.GenerateRandomID()
			if err != nil {
				return err
			}
			stored.ID = id
		}
		if err := tx.Set(s.recurringCol().Doc(stored.ID), toFirestoreRecurringDoc(stored)); err != nil {
			return err
		}
		result = stored
		return nil
	})
	if err != nil {
		return queue.RecurringTask{}, err
	}
	return result.Clone(), nil
}

// TriggerDueRecurringTasks spawns Inbox items for all due non-paused recurring tasks in Firestore.
func (s *FirestoreStore) TriggerDueRecurringTasks(ctx context.Context, now time.Time) ([]queue.Item, error) {
	now = now.UTC()
	iter := s.recurringCol().Where("paused", "==", false).Documents(ctx)
	defer iter.Stop()

	var dueIDs []string
	for {
		doc, err := iter.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("query due recurring tasks: %w", err)
		}
		var d firestoreRecurringDoc
		if err := doc.DataTo(&d); err != nil {
			return nil, fmt.Errorf("decode recurring task %q: %w", doc.Ref.ID, err)
		}
		if !d.NextRunAt.After(now) {
			dueIDs = append(dueIDs, doc.Ref.ID)
		}
	}
	if len(dueIDs) == 0 {
		return nil, nil
	}

	var spawned []queue.Item
	for _, id := range dueIDs {
		var placed queue.Item
		var didFire bool
		err := s.client.RunTransaction(ctx, func(ctx context.Context, tx *firestore.Transaction) error {
			docRef := s.recurringCol().Doc(id)
			snap, err := tx.Get(docRef)
			if err != nil {
				if status.Code(err) == codes.NotFound {
					return nil
				}
				return err
			}
			var d firestoreRecurringDoc
			if err := snap.DataTo(&d); err != nil {
				return err
			}
			if d.ID == "" {
				d.ID = docRef.ID
			}
			rt := d.toRecurringTask()
			if rt.Paused || rt.NextRunAt.After(now) {
				return nil
			}
			next, err := queue.NextRunTime(rt.Schedule, now)
			if err != nil {
				return err
			}
			itemID, err := queue.GenerateRandomID()
			if err != nil {
				return err
			}
			item := queue.BuildTriggeredInboxItem(rt, now)
			item.ID = itemID

			inboxItems, err := s.queryQueueItems(ctx, tx, queue.QueueInbox)
			if err != nil {
				return err
			}
			inboxItems, placed = queue.InsertAndRenumberItems(inboxItems, item, 0)
			for _, it := range inboxItems {
				if err := tx.Set(s.col().Doc(it.ID), toFirestoreDoc(it)); err != nil {
					return err
				}
			}

			rt.LastRunAt = now
			rt.NextRunAt = next
			rt.UpdatedAt = now
			if err := tx.Set(docRef, toFirestoreRecurringDoc(rt)); err != nil {
				return err
			}
			didFire = true
			return nil
		})
		if err != nil {
			return spawned, err
		}
		if didFire {
			spawned = append(spawned, placed.Clone())
		}
	}
	return spawned, nil
}

// DeliverDueItems moves due non-terminal items from Scheduled to Inbox in Firestore.
func (s *FirestoreStore) DeliverDueItems(ctx context.Context, now time.Time) ([]queue.Item, error) {
	now = now.UTC()
	scheduled, err := s.queryQueueItems(ctx, nil, queue.QueueScheduled)
	if err != nil {
		return nil, err
	}
	var due []queue.Item
	for _, it := range scheduled {
		if !queue.IsTerminalStatus(it.Status) && !it.DeliverAt.IsZero() && !it.DeliverAt.After(now) {
			due = append(due, it)
		}
	}
	if len(due) == 0 {
		return nil, nil
	}

	var delivered []queue.Item
	err = s.client.RunTransaction(ctx, func(ctx context.Context, tx *firestore.Transaction) error {
		schedItems, err := s.queryQueueItems(ctx, tx, queue.QueueScheduled)
		if err != nil {
			return err
		}
		var stillScheduled []queue.Item
		var toDeliver []queue.Item
		for _, it := range schedItems {
			if !queue.IsTerminalStatus(it.Status) && !it.DeliverAt.IsZero() && !it.DeliverAt.After(now) {
				toDeliver = append(toDeliver, it)
			} else {
				stillScheduled = append(stillScheduled, it)
			}
		}
		if len(toDeliver) == 0 {
			return nil
		}
		for i := range stillScheduled {
			stillScheduled[i].Position = i + 1
		}

		inboxItems, err := s.queryQueueItems(ctx, tx, queue.QueueInbox)
		if err != nil {
			return err
		}
		delivered = make([]queue.Item, 0, len(toDeliver))
		for _, it := range toDeliver {
			it.Queue = queue.QueueInbox
			it.DeliverAt = time.Time{}
			it.UpdatedAt = now
			var placed queue.Item
			inboxItems, placed = queue.InsertAndRenumberItems(inboxItems, it, 0)
			delivered = append(delivered, placed.Clone())
		}

		for _, it := range stillScheduled {
			if err := tx.Set(s.col().Doc(it.ID), toFirestoreDoc(it)); err != nil {
				return err
			}
		}
		for _, it := range inboxItems {
			if err := tx.Set(s.col().Doc(it.ID), toFirestoreDoc(it)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return delivered, nil
}

func (s *FirestoreStore) queryQueueItems(ctx context.Context, tx *firestore.Transaction, q queue.QueueName) ([]queue.Item, error) {
	query := s.col().Where("queue", "==", string(q))
	var iter *firestore.DocumentIterator
	if tx != nil {
		iter = tx.Documents(query)
	} else {
		iter = query.Documents(ctx)
	}
	defer iter.Stop()

	var items []queue.Item
	for {
		doc, err := iter.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("query queue %q: %w", q, err)
		}
		var d firestoreItemDoc
		if err := doc.DataTo(&d); err != nil {
			return nil, fmt.Errorf("decode document %q: %w", doc.Ref.ID, err)
		}
		if d.ID == "" {
			d.ID = doc.Ref.ID
		}
		items = append(items, d.toItem())
	}

	queue.SortItemsByPosition(items)
	for i := range items {
		items[i].Position = i + 1
	}
	return items, nil
}
