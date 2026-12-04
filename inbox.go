package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"time"
)

// Inbox names an ordered stream of typed messages for an embedded workflow.
// Messages can arrive before the worker first reaches the inbox.
type Inbox[T any] string

// Schema returns this inbox's payload contract for Engine.RegisterMessages.
func (i Inbox[T]) Schema() MessageSchema {
	return MessageSchema{key: messageKey{kind: CheckpointInbox, name: string(i)}, payload: reflect.TypeFor[T]()}
}

// Send appends a message using an application-owned ID. Repeating the ID and
// encoded value is safe until the run is purged.
func (i Inbox[T]) Send(ctx context.Context, engine *Engine, runID, messageID string, value T) error {
	return engine.SendMessage(ctx, runID, string(i), messageID, value)
}

// Next consumes the oldest unread message at a named checkpoint. Use a
// different checkpoint name for each read. Return its error to the engine to
// park when the inbox is empty. Replay returns the originally consumed value.
func (i Inbox[T]) Next(run *Run, checkpoint string) (T, error) {
	value, _, err := i.next(run, checkpoint, 0)
	return value, err
}

// NextWithin waits for the next message until a durable deadline. A timeout
// returns received false and leaves late messages for a subsequent read.
func (i Inbox[T]) NextWithin(run *Run, checkpoint string, timeout time.Duration) (value T, received bool, err error) {
	if timeout <= 0 {
		return value, false, ErrInvalid
	}
	return i.next(run, checkpoint, timeout)
}

// next shares the input schema and result decoding across both wait modes.
func (i Inbox[T]) next(run *Run, checkpoint string, timeout time.Duration) (T, bool, error) {
	var value T
	message, err := run.readInbox(string(i), checkpoint, timeout)
	if err != nil || message.Value == nil {
		return value, false, err
	}
	if err := json.Unmarshal(message.Value, &value); err != nil {
		return value, false, run.messageMismatch(MessageFailure{
			Kind: CheckpointInbox, Name: string(i), Checkpoint: checkpoint, MessageID: message.ID,
		})
	}
	return value, true, nil
}

type inboxMessage struct {
	ID    string          `json:"id"`
	Value json.RawMessage `json:"value"`
	At    time.Time       `json:"at,omitzero"`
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
		if err := e.validateMessage(state.Definition, CheckpointInbox, inbox, value); err != nil {
			return false, err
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
		now := e.now().UTC()
		queue.Messages = append(queue.Messages, inboxMessage{ID: messageID, Value: value, At: now})
		state.Inboxes[inbox] = queue
		state.Version = max(state.Version, inboxStateVersion)
		if state.Status == Waiting && state.Wait.Inbox == inbox && (record.DueAt.IsZero() || now.Before(record.DueAt)) {
			record.DueAt = now
		}
		return true, nil
	})
}

// readInbox saves the consumed position and advances the inbox cursor in one write.
func (r *Run) readInbox(inbox, checkpoint string, timeout time.Duration) (inboxMessage, error) {
	if !validName(inbox) {
		return inboxMessage{}, ErrInvalid
	}
	state, err := r.operation(checkpoint, "inbox")
	if err != nil {
		return inboxMessage{}, err
	}
	entry := state.History[checkpoint]
	if entry.Inbox != "" && entry.Inbox != inbox {
		return inboxMessage{}, r.replayMismatch(checkpoint, ErrInvalid)
	}
	if entry.Kind != "" && (timeout == 0) != entry.Deadline.IsZero() {
		return inboxMessage{}, r.replayMismatch(checkpoint, ErrInvalid)
	}
	queue := state.Inboxes[inbox]
	if queue.Read < 0 || queue.Read > len(queue.Messages) {
		return inboxMessage{}, ErrState
	}
	if entry.Resolved {
		if entry.Position == 0 && !entry.Deadline.IsZero() {
			return inboxMessage{}, nil
		}
		if entry.Position < 1 || entry.Position > queue.Read {
			return inboxMessage{}, ErrState
		}
		return queue.Messages[entry.Position-1], nil
	}
	if r.checking {
		deadline := checkpointDeadline(entry, timeout, r.checkAt)
		if inboxHasMessage(queue, deadline) {
			message := queue.Messages[queue.Read]
			// Subsequent reads in this preview must use the simulated position.
			queue.Read++
			r.initial.Inboxes[inbox] = queue
			return message, nil
		}
		if deadlineElapsed(deadline, r.checkAt) {
			return inboxMessage{}, nil
		}
		r.park = suspension{Name: checkpoint, Inbox: inbox, Deadline: deadline}
		return inboxMessage{}, errSuspended
	}
	var message inboxMessage
	var next historyEntry
	err = r.save(func(_ *Record, current *runState) {
		message = inboxMessage{}
		queue := current.Inboxes[inbox]
		next = current.History[checkpoint]
		now := r.engine.now().UTC()
		if next.Kind == "" {
			next.Deadline = checkpointDeadline(next, timeout, now)
			next.Kind, next.Inbox = "inbox", inbox
		}
		if inboxHasMessage(queue, next.Deadline) {
			message = queue.Messages[queue.Read]
			queue.Read++
			next.Position, next.Resolved = queue.Read, true
			current.Inboxes[inbox] = queue
		} else if deadlineElapsed(next.Deadline, now) {
			next.Resolved = true
		}
		saveOperation(current, checkpoint, next)
		current.Version = max(current.Version, inboxStateVersion)
		if timeout > 0 {
			current.Version = max(current.Version, guardedStateVersion)
		}
	})
	if err != nil {
		r.storeErr = err
		return inboxMessage{}, err
	}
	if !next.Resolved {
		r.park = suspension{Name: checkpoint, Inbox: inbox, Deadline: next.Deadline}
		return inboxMessage{}, errSuspended
	}
	return message, nil
}

// inboxReady closes the race between checkpointing an empty inbox and parking.
func inboxReady(state runState, park suspension) bool {
	return inboxHasMessage(state.Inboxes[park.Inbox], park.Deadline)
}

// inboxHasMessage keeps an arrival at or after the deadline for the next read.
func inboxHasMessage(queue inboxState, deadline time.Time) bool {
	return queue.Read >= 0 && queue.Read < len(queue.Messages) && (deadline.IsZero() || queue.Messages[queue.Read].At.Before(deadline))
}
