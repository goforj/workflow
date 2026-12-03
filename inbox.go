package workflow

import (
	"bytes"
	"context"
	"encoding/json"
)

// Inbox names an ordered stream of typed messages for an embedded workflow.
// Messages can arrive before the worker first reaches the inbox.
type Inbox[T any] string

// Send appends a message using an application-owned ID. Repeating the ID and
// encoded value is safe until the run is purged.
func (i Inbox[T]) Send(ctx context.Context, engine *Engine, runID, messageID string, value T) error {
	return engine.SendMessage(ctx, runID, string(i), messageID, value)
}

// Next consumes the oldest unread message at a named checkpoint. Use a
// different checkpoint name for each read. Return its error to the engine to
// park when the inbox is empty. Replay returns the originally consumed value.
func (i Inbox[T]) Next(run *Run, checkpoint string) (T, error) {
	var value T
	raw, err := run.readInbox(string(i), checkpoint)
	if err != nil {
		return value, err
	}
	if err := json.Unmarshal(raw, &value); err != nil {
		return value, ErrState
	}
	return value, nil
}

type inboxMessage struct {
	ID    string          `json:"id"`
	Value json.RawMessage `json:"value"`
}

type inboxState struct {
	Messages []inboxMessage `json:"messages"`
	Read     int            `json:"read,omitempty"`
}

// SendMessage appends in successful write order. An inbox accepts each message
// ID once. The run retains up to 128 messages across its inboxes, including
// messages already checkpointed for replay.
func (e *Engine) SendMessage(ctx context.Context, runID, inbox, messageID string, input any) error {
	if !validName(inbox) || !validName(messageID) {
		return ErrInvalid
	}
	value, err := encodeValue(input)
	if err != nil {
		return err
	}
	return e.change(ctx, runID, func(record *Record, state *runState) (bool, error) {
		queue := state.Inboxes[inbox]
		for _, message := range queue.Messages {
			if message.ID == messageID {
				if !bytes.Equal(message.Value, value) {
					return false, ErrConflict
				}
				return false, nil
			}
		}
		if terminal(state.Status) {
			return false, ErrClosed
		}
		count := 0
		for _, inbox := range state.Inboxes {
			count += len(inbox.Messages)
		}
		if count >= maxEntries {
			return false, ErrLimit
		}
		if state.Inboxes == nil {
			state.Inboxes = make(map[string]inboxState)
		}
		queue.Messages = append(queue.Messages, inboxMessage{ID: messageID, Value: value})
		state.Inboxes[inbox] = queue
		state.Version = max(state.Version, inboxStateVersion)
		if state.Status == Waiting && state.Wait.Inbox == inbox && record.DueAt.IsZero() {
			record.DueAt = e.now().UTC()
		}
		return true, nil
	})
}

// readInbox saves the consumed position and advances the inbox cursor in one write.
func (r *Run) readInbox(inbox, checkpoint string) (json.RawMessage, error) {
	if !validName(inbox) {
		return nil, ErrInvalid
	}
	state, err := r.operation(checkpoint, "inbox")
	if err != nil {
		return nil, err
	}
	entry := state.History[checkpoint]
	if entry.Inbox != "" && entry.Inbox != inbox {
		return nil, ErrInvalid
	}
	queue := state.Inboxes[inbox]
	if queue.Read < 0 || queue.Read > len(queue.Messages) {
		return nil, ErrState
	}
	if entry.Resolved {
		if entry.Position < 1 || entry.Position > queue.Read {
			return nil, ErrState
		}
		return queue.Messages[entry.Position-1].Value, nil
	}
	var raw json.RawMessage
	err = r.save(func(_ *Record, current *runState) {
		raw = nil
		queue := current.Inboxes[inbox]
		entry := historyEntry{Kind: "inbox", Inbox: inbox}
		if queue.Read < len(queue.Messages) {
			raw = queue.Messages[queue.Read].Value
			queue.Read++
			entry.Position = queue.Read
			entry.Resolved = true
			current.Inboxes[inbox] = queue
		}
		if current.History == nil {
			current.History = make(map[string]historyEntry)
		}
		current.History[checkpoint] = entry
		current.Version = max(current.Version, inboxStateVersion)
	})
	if err != nil {
		r.storeErr = err
		return nil, err
	}
	if raw == nil {
		r.park = suspension{Name: checkpoint, Inbox: inbox}
		return nil, errSuspended
	}
	return raw, nil
}

// inboxReady closes the race between checkpointing an empty inbox and parking.
func inboxReady(state runState, park suspension) bool {
	queue := state.Inboxes[park.Inbox]
	return queue.Read < len(queue.Messages)
}
