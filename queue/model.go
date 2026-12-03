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
	"fmt"
	"maps"
	"slices"
	"time"
)

// QueueName identifies a named queue.
type QueueName string

const (
	QueueInbox          QueueName = "Inbox"
	QueueOutbox         QueueName = "Outbox"
	QueueNeedsAttention QueueName = "Needs Attention"
	QueueScheduled      QueueName = "Scheduled"
	QueueArchive        QueueName = "Archive"
)

// StandardQueues defines the fixed set of queues in canonical order.
var StandardQueues = []QueueName{
	QueueNeedsAttention,
	QueueInbox,
	QueueOutbox,
	QueueScheduled,
	QueueArchive,
}

// ValidateQueue checks whether q is one of the supported standard queues.
func ValidateQueue(q QueueName) error {
	if slices.Contains(StandardQueues, q) {
		return nil
	}
	return fmt.Errorf("invalid queue %q (valid queues: Needs Attention, Inbox, Outbox, Scheduled, Archive)", q)
}

// Status represents the lifecycle state of an Item.
type Status string

const (
	StatusOpen       Status = "open"
	StatusInProgress Status = "in_progress"
	StatusBlocked    Status = "blocked"
	StatusDone       Status = "done"
	StatusCancelled  Status = "cancelled"
)

// ValidStatuses lists all supported item statuses.
var ValidStatuses = []Status{
	StatusOpen,
	StatusInProgress,
	StatusBlocked,
	StatusDone,
	StatusCancelled,
}

// ValidateStatus checks whether s is a valid item status.
func ValidateStatus(s Status) error {
	if slices.Contains(ValidStatuses, s) {
		return nil
	}
	return fmt.Errorf("invalid status %q (valid statuses: open, in_progress, blocked, done, cancelled)", s)
}

// IsTerminalStatus returns true if the status should automatically move the item to Archive.
func IsTerminalStatus(s Status) bool {
	return s == StatusDone || s == StatusCancelled
}

// Comment represents a single entry in an Item's comment thread.
type Comment struct {
	Author    string    `json:"author" jsonschema:"Identity string of the comment author"`
	Text      string    `json:"text" jsonschema:"Markdown or plain text content of the comment"`
	CreatedAt time.Time `json:"created_at" jsonschema:"RFC3339 timestamp when the comment was created"`
}

// Item represents a single task/message in a queue.
type Item struct {
	ID        string         `json:"id" jsonschema:"Unique identifier of the item"`
	Title     string         `json:"title" jsonschema:"Short summary title of the item"`
	Status    Status         `json:"status" jsonschema:"Lifecycle status (open, in_progress, blocked, done, cancelled)"`
	Queue     QueueName      `json:"queue" jsonschema:"Queue name (Inbox, Outbox, Needs Attention, Archive)"`
	Position  int            `json:"position" jsonschema:"1-indexed position within the queue"`
	Text      string         `json:"text,omitempty" jsonschema:"Detailed description or body text"`
	Comments  []Comment      `json:"comments,omitempty" jsonschema:"Ordered thread of comments on the item"`
	Data      map[string]any `json:"data,omitempty" jsonschema:"Arbitrary structured key-value metadata"`
	Links     []string       `json:"links,omitempty" jsonschema:"List of URLs, URIs, or item references"`
	Owner     string         `json:"owner" jsonschema:"Identity string of the item owner (requester)"`
	Assignee  string         `json:"assignee,omitempty" jsonschema:"Identity string of the user or agent currently working on the item"`
	DeliverAt time.Time      `json:"deliver_at" jsonschema:"Optional RFC3339 UTC timestamp for delayed one-time delivery to Inbox"`
	UpdatedAt time.Time      `json:"updated_at" jsonschema:"RFC3339 timestamp of last modification"`
}

// Clone returns a deep copy of the Item so callers cannot mutate store state.
func (it Item) Clone() Item {
	out := it
	out.Comments = slices.Clone(it.Comments)
	out.Data = maps.Clone(it.Data)
	out.Links = slices.Clone(it.Links)
	return out
}

// QueueSummary summarizes a queue for list_queues.
type QueueSummary struct {
	Name        QueueName `json:"name" jsonschema:"Name of the queue"`
	TotalCount  int       `json:"total_count" jsonschema:"Total number of items in the queue across all owners"`
	CallerCount int       `json:"caller_count" jsonschema:"Number of items in the queue owned by or assigned to the caller identity"`
}

// GetQueueOptions specifies filtering and pagination parameters for GetQueue.
type GetQueueOptions struct {
	Identity  string
	Queue     QueueName
	Owner     string
	Assignee  string
	AllOwners bool
	Status    Status
	Limit     int
	Offset    int
}

// RecurringTask defines a scheduled task template that spawns an Inbox Item
// whenever its schedule triggers.
type RecurringTask struct {
	ID        string         `json:"id" jsonschema:"Unique identifier of the recurring task"`
	Title     string         `json:"title" jsonschema:"Title for spawned Inbox items"`
	Text      string         `json:"text,omitempty" jsonschema:"Markdown description for spawned Inbox items"`
	Data      map[string]any `json:"data,omitempty" jsonschema:"Arbitrary structured key-value metadata for spawned items"`
	Links     []string       `json:"links,omitempty" jsonschema:"List of URLs, URIs, or item references for spawned items"`
	Owner     string         `json:"owner" jsonschema:"Identity string of the task owner (requester)"`
	Assignee  string         `json:"assignee,omitempty" jsonschema:"Optional default assignee for spawned items"`
	Schedule  string         `json:"schedule" jsonschema:"5-field UTC cron expression (e.g. '0 9 * * 1-5') or '@hourly', '@daily', '@weekly', '@monthly', '@every 15m'"`
	Paused    bool           `json:"paused" jsonschema:"Whether the recurring schedule is paused"`
	NextRunAt time.Time      `json:"next_run_at" jsonschema:"RFC3339 UTC timestamp of the next scheduled trigger"`
	LastRunAt time.Time      `json:"last_run_at" jsonschema:"RFC3339 UTC timestamp of the most recent trigger"`
	UpdatedAt time.Time      `json:"updated_at" jsonschema:"RFC3339 UTC timestamp of last modification"`
}

// Clone returns a deep copy of the RecurringTask so callers cannot mutate store state.
func (rt RecurringTask) Clone() RecurringTask {
	out := rt
	out.Data = maps.Clone(rt.Data)
	out.Links = slices.Clone(rt.Links)
	return out
}

// ListRecurringOptions specifies filtering parameters for ListRecurringTasks.
type ListRecurringOptions struct {
	Identity      string
	Owner         string
	AllOwners     bool
	IncludePaused bool
}
