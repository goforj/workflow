package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	stateVersion         = 1
	retryStateVersion    = 2
	extendedStateVersion = 3
	inboxStateVersion    = 4
	retryIDStateVersion  = 5
	guardedStateVersion  = 6
	maxNameBytes         = 128
	maxValueSize         = 16 << 10
	maxEntries           = 128
)

var (
	// ErrNotFound indicates that the store has no run for the given ID.
	ErrNotFound = errors.New("workflow: run not found")
	// ErrConflict indicates an identity conflict or a stale revision precondition.
	ErrConflict = errors.New("workflow: conflicting value")
	// ErrDefinition indicates that a worker lacks the registered workflow definition.
	ErrDefinition = errors.New("workflow: definition not registered")
	// ErrInvalid indicates an invalid name, duration, configuration, or step sequence.
	ErrInvalid = errors.New("workflow: invalid argument or workflow operation")
	// ErrLimit indicates that a value or operation count exceeded the run's limits.
	ErrLimit = errors.New("workflow: run limit exceeded")
	// ErrClosed indicates that the operation requires a run in a different status.
	ErrClosed = errors.New("workflow: operation unavailable in this run status")
	// ErrLeaseLost indicates that this worker's claim can no longer commit progress.
	ErrLeaseLost = errors.New("workflow: worker lease lost")
	// ErrState indicates that persisted state cannot be read by this version.
	ErrState = errors.New("workflow: invalid or unsupported persisted state")
	// ErrStateVersion indicates that the run was written by a newer engine.
	ErrStateVersion = fmt.Errorf("%w: newer state version", ErrState)
	// ErrCommitUnknown indicates the store returned an error from a write that
	// may have committed. The error also wraps the underlying store error.
	ErrCommitUnknown = errors.New("workflow: storage commit outcome unknown")

	errSuspended      = errors.New("workflow: run suspended")
	errResultEncoding = errors.New("workflow: result encoding failed")
)

// Status describes the durable state of a workflow run.
type Status string

const (
	// Pending identifies a run ready for its first or next attempt.
	Pending Status = "pending"
	// Running identifies a run claimed by a worker.
	Running Status = "running"
	// Waiting identifies a run parked until a deadline or signal.
	Waiting Status = "waiting"
	// Paused identifies a run suspended by a backend operator.
	Paused Status = "paused"
	// Completed identifies a run whose function returned successfully.
	Completed Status = "completed"
	// Failed identifies a run whose function returned an error or panicked.
	Failed Status = "failed"
	// Canceled identifies a run stopped by its caller.
	Canceled Status = "canceled"
)

// Snapshot describes a run without exposing inputs or recorded step values.
type Snapshot struct {
	ID         string
	Definition string
	Status     Status
	DueAt      time.Time
	WaitingFor string
	Failure    string
}

// Config controls how long one worker can advance a run. A zero Lease uses one
// minute. Clock defaults to the process wall clock. Producers and workers
// sharing a store need synchronized clocks. A custom Clock must be safe for
// concurrent use and return nonzero times on the same time scale.
type Config struct {
	Lease time.Duration
	Clock func() time.Time
}

// Engine advances runs through one or more steps. The store and workflow
// definitions can be shared by concurrent workers.
type Engine struct {
	store Store
	lease time.Duration
	now   func() time.Time

	mu           sync.RWMutex
	definitions  map[string]definition
	messages     map[string]map[messageKey]MessageSchema
	observer     Observer
	stepObserver func(StepEvent)
}

type definition struct {
	handle  func(*Run, json.RawMessage) (json.RawMessage, error)
	guarded bool
}

type runState struct {
	Version        int                     `json:"version"`
	Definition     string                  `json:"definition"`
	Input          json.RawMessage         `json:"input"`
	Status         Status                  `json:"status"`
	Claim          int64                   `json:"claim,omitempty"`
	Wait           suspension              `json:"wait"`
	Failure        string                  `json:"failure,omitempty"`
	FailureStep    *string                 `json:"failure_step,omitempty"`
	MessageFailure *MessageFailure         `json:"message_failure,omitempty"`
	Result         json.RawMessage         `json:"result,omitempty"`
	Purged         bool                    `json:"purged,omitempty"`
	History        map[string]historyEntry `json:"history,omitempty"`
	Signals        map[string]signal       `json:"signals,omitempty"`
	Inboxes        map[string]inboxState   `json:"inboxes,omitempty"`
	DispatchUntil  *time.Time              `json:"dispatch_until,omitempty"`
	RetryIDs       map[string]struct{}     `json:"retry_ids,omitempty"`
	RetryTargets   map[string]int64        `json:"retry_targets,omitempty"`
	Order          []string                `json:"order,omitempty"`
	Guarded        bool                    `json:"guarded,omitempty"`
	ClaimLosses    int                     `json:"claim_losses,omitempty"`
}

type signal struct {
	At    time.Time       `json:"at"`
	Value json.RawMessage `json:"value"`
}

type historyEntry struct {
	Kind     string          `json:"kind"`
	Active   bool            `json:"active,omitempty"`
	Value    json.RawMessage `json:"value,omitempty"`
	Deadline time.Time       `json:"deadline,omitempty"`
	Resolved bool            `json:"resolved,omitempty"`
	Retry    *stepRetry      `json:"retry,omitempty"`
	Inbox    string          `json:"inbox,omitempty"`
	Position int             `json:"position,omitempty"`
}

type suspension struct {
	Name     string    `json:"name,omitempty"`
	Deadline time.Time `json:"deadline,omitempty"`
	Signal   bool      `json:"signal,omitempty"`
	Inbox    string    `json:"inbox,omitempty"`
}

// New constructs an engine around the caller-owned store.
func New(store Store, config Config) (*Engine, error) {
	if store == nil || config.Lease < 0 {
		return nil, ErrInvalid
	}
	if config.Lease == 0 {
		config.Lease = time.Minute
	}
	if config.Clock == nil {
		config.Clock = time.Now
	}
	return &Engine{store: store, lease: config.Lease, now: config.Clock, definitions: make(map[string]definition)}, nil
}

// Register binds a typed Go function to a stable definition name. Keep the name
// and its input encoding compatible until runs created with it finish.
func Register[T any](engine *Engine, name string, handle func(*Run, T) error) error {
	if handle == nil {
		return ErrInvalid
	}
	return register(engine, name, false, func(run *Run, input T) (json.RawMessage, error) {
		return nil, handle(run, input)
	})
}

// register shares the durable name and input contract between workflow definitions.
func register[T any](engine *Engine, name string, guarded bool, handle func(*Run, T) (json.RawMessage, error)) error {
	if !validName(name) {
		return ErrInvalid
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if _, exists := engine.definitions[name]; exists {
		return ErrConflict
	}
	engine.definitions[name] = definition{guarded: guarded, handle: func(run *Run, raw json.RawMessage) (json.RawMessage, error) {
		var input T
		if err := decodeValue(raw, &input); err != nil {
			return nil, run.replayMismatch("workflow input", ErrState)
		}
		return handle(run, input)
	}}
	return nil
}

// Start persists a run that a worker can advance. Repeating the same ID,
// definition, and JSON input is safe even after an ambiguous storage error.
// A registration through Definition requires ordered replay. Use the original
// registration path to reconcile a start for an older, unordered run.
// After a run is purged its ID remains reserved and Start returns ErrPurged.
func (e *Engine) Start(ctx context.Context, id, name string, input any) error {
	registered := e.definition(name)
	if registered.handle == nil && validName(id) {
		return ErrDefinition
	}
	_, err := e.start(ctx, id, name, input, registered.guarded)
	return err
}

// start persists a run and distinguishes an accepted retry from a new run.
func (e *Engine) start(ctx context.Context, id, name string, input any, guarded bool) (StartOutcome, error) {
	if !validName(id) {
		return "", ErrInvalid
	}
	value, err := encodeValue(input)
	if err != nil {
		return "", err
	}
	record := Record{ID: id, DueAt: e.now().UTC()}
	state := runState{Version: stateVersion, Definition: name, Input: value, Status: Pending}
	if guarded {
		state.Version, state.Guarded = guardedStateVersion, true
	}
	created, err := e.persist(ctx, record, state, nil)
	if err != nil {
		return "", err
	}
	if created {
		e.emit(ctx, record, state, "")
		return StartedNew, nil
	}
	_, existing, err := e.load(ctx, id)
	if err != nil {
		return "", err
	}
	if existing.Purged {
		return "", ErrPurged
	}
	if existing.Definition != name || !bytes.Equal(existing.Input, value) {
		return "", ErrConflict
	}
	if guarded && !existing.Guarded {
		return "", fmt.Errorf("%w: existing run has unordered checkpoints", ErrConflict)
	}
	return StartedExisting, nil
}

// Inspect returns the last committed status of a run.
func (e *Engine) Inspect(ctx context.Context, id string) (Snapshot, error) {
	record, state, err := e.load(ctx, id)
	if err != nil {
		return Snapshot{}, err
	}
	return snapshot(record, state), nil
}

// snapshot keeps status and checkpoint inspection consistent for the same stored revision.
func snapshot(record Record, state runState) Snapshot {
	return Snapshot{
		ID: record.ID, Definition: state.Definition, Status: state.Status, DueAt: record.DueAt,
		WaitingFor: state.Wait.Name, Failure: state.Failure,
	}
}

// Due lists scheduled run IDs, including expired worker claims. Use ListDue
// to page through unreadable records or filter for this worker's definitions.
func (e *Engine) Due(ctx context.Context, limit int) ([]string, error) {
	if limit < 1 {
		return nil, ErrInvalid
	}
	return e.store.Due(ctx, e.now().UTC(), limit)
}

// Signal saves a value for a named wait, including when it arrives early.
// Repeating the same value is safe. Each name accepts one value per run.
func (e *Engine) Signal(ctx context.Context, id, name string, input any) error {
	if !validName(name) {
		return ErrInvalid
	}
	value, err := encodeValue(input)
	if err != nil {
		return err
	}
	return e.change(ctx, id, func(record *Record, state *runState) (bool, error) {
		if old, exists := state.Signals[name]; exists {
			if !bytes.Equal(old.Value, value) {
				return false, ErrConflict
			}
			return false, nil
		}
		if terminal(state.Status) {
			return false, ErrClosed
		}
		if err := e.validateMessage(state.Definition, CheckpointSignal, name, value); err != nil {
			return false, err
		}
		if len(state.Signals) >= maxEntries {
			return false, ErrLimit
		}
		if state.Signals == nil {
			state.Signals = make(map[string]signal)
		}
		now := e.now().UTC()
		state.Signals[name] = signal{At: now, Value: value}
		if state.Status == Waiting && state.Wait.Signal && state.Wait.Name == name &&
			(record.DueAt.IsZero() || now.Before(record.DueAt)) {
			record.DueAt = now
		}
		return true, nil
	})
}

// Cancel stops an unfinished run and revokes its worker claim. An external call
// can still complete if cancellation races with or follows the final claim check
// before the callback. The revocation fences all subsequent worker writes.
func (e *Engine) Cancel(ctx context.Context, id string) error {
	return e.change(ctx, id, func(record *Record, state *runState) (bool, error) {
		switch state.Status {
		case Canceled:
			return false, nil
		case Completed, Failed:
			return false, ErrClosed
		}
		state.Version = max(state.Version, retryStateVersion)
		state.Status = Canceled
		state.Claim = 0
		state.Wait = suspension{}
		record.DueAt = time.Time{}
		return true, nil
	})
}

// Retry makes a failed run eligible for another attempt with the same checkpoints.
// Use RetryWithID when the caller needs to reconcile an uncertain commit.
func (e *Engine) Retry(ctx context.Context, id string) error {
	return e.retry(ctx, id, "", 0)
}

// RetryWithID retries a failed run and records the application-owned command ID
// in the same write. Repeating an accepted ID is safe until the run is purged,
// even if a worker has already advanced the run again. Each run keeps up to 128
// IDs. Only use this operation once all workers and producers support it.
func (e *Engine) RetryWithID(ctx context.Context, id, commandID string) error {
	if !validName(commandID) {
		return ErrInvalid
	}
	return e.retry(ctx, id, commandID, 0)
}

// RetryFailed retries only the failed revision returned by InspectRevision.
// Keep the same command ID and revision when reconciling an uncertain write.
func (e *Engine) RetryFailed(ctx context.Context, id string, revision int64, commandID string) error {
	if revision < 1 || !validName(commandID) {
		return ErrInvalid
	}
	return e.retry(ctx, id, commandID, revision)
}

// retry applies the same recovery transition with or without a command receipt.
func (e *Engine) retry(ctx context.Context, id, commandID string, revision int64) error {
	return e.change(ctx, id, func(record *Record, state *runState) (bool, error) {
		if state.Purged {
			return false, ErrPurged
		}
		if _, accepted := state.RetryIDs[commandID]; accepted {
			if revision != 0 && state.RetryTargets[commandID] != revision {
				return false, ErrConflict
			}
			return false, nil
		}
		if revision != 0 && record.Revision != revision {
			return false, ErrConflict
		}
		if state.Status != Failed {
			return false, ErrClosed
		}
		if commandID != "" {
			if len(state.RetryIDs) >= maxEntries {
				return false, ErrLimit
			}
			if state.RetryIDs == nil {
				state.RetryIDs = make(map[string]struct{})
			}
			state.RetryIDs[commandID] = struct{}{}
			state.Version = max(state.Version, retryIDStateVersion)
			if revision != 0 {
				if state.RetryTargets == nil {
					state.RetryTargets = make(map[string]int64)
				}
				state.RetryTargets[commandID] = revision
				state.Version = max(state.Version, guardedStateVersion)
			}
		}
		resetFailedStep(state)
		state.Status = Pending
		state.Failure = ""
		state.FailureStep = nil
		state.MessageFailure = nil
		state.ClaimLosses = 0
		record.DueAt = e.now().UTC()
		return true, nil
	})
}

// Advance claims one due run and executes it until it waits or finishes. Duplicate
// deliveries and early deliveries are safe. Business failures appear in Inspect.
func (e *Engine) Advance(ctx context.Context, id string) error {
	claim := ctx
	var cancelClaim context.CancelFunc
	// An existing worker deadline owns its cancellation cause.
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > e.lease {
		claim, cancelClaim = context.WithTimeout(ctx, e.lease)
		defer cancelClaim()
	}
	for {
		if err := claim.Err(); err != nil {
			return err
		}
		record, state, err := e.load(claim, id)
		if err != nil {
			return err
		}
		now := e.now().UTC()
		if record.DueAt.IsZero() || record.DueAt.After(now) {
			return nil
		}
		handle := e.definition(state.Definition).handle
		if handle == nil {
			return ErrDefinition
		}
		previous := state.Status
		var finishedAt *time.Time
		if state.Guarded && previous == Running {
			state.ClaimLosses++
			if state.ClaimLosses >= maxClaimLosses {
				state.Status, state.Failure, state.Claim = Failed, "worker lease repeatedly expired", 0
				record.DueAt = time.Time{}
				finishedAt = &now
			}
		}
		if finishedAt == nil {
			record.DueAt = now.Add(e.lease)
			state.Status = Running
			state.Claim = record.Revision + 1
			state.Wait = suspension{}
			state.DispatchUntil = nil
		}
		committed, err := e.persist(claim, record, state, finishedAt)
		if err != nil {
			return err
		}
		// A concurrent message can change the revision while the run stays due.
		if !committed {
			continue
		}
		if cancelClaim != nil {
			cancelClaim()
		}
		e.emit(ctx, record, state, previous)
		if finishedAt != nil {
			return nil
		}
		return e.advanceClaim(ctx, record, state, handle)
	}
}

// advanceClaim executes and settles a run only after its lease is confirmed.
func (e *Engine) advanceClaim(ctx context.Context, record Record, state runState, handle func(*Run, json.RawMessage) (json.RawMessage, error)) error {
	remaining := record.DueAt.Sub(e.now())
	if remaining <= 0 {
		return ErrLeaseLost
	}
	work, cancel := context.WithTimeoutCause(ctx, remaining, ErrLeaseLost)
	defer cancel()
	run := &Run{
		engine: e, ctx: work, id: record.ID, claim: state.Claim, deadline: record.DueAt,
		initial: runState{History: state.History, Inboxes: state.Inboxes, Guarded: state.Guarded, Order: state.Order},
		used:    make(map[string]struct{}),
	}
	result, failure, failedStep := invoke(handle, run, state.Input)
	var badMessage *MessageFailure
	if run.checkReplayEnd() != nil {
		failure = "workflow checkpoint replay mismatch"
		failedStep = run.unreadableStep
		badMessage = run.badMessage
	}
	if context.Cause(work) == ErrLeaseLost {
		return ErrLeaseLost
	}
	if run.storeErr != nil {
		return run.storeErr
	}
	if err := work.Err(); err != nil {
		return err
	}
	return run.save(func(record *Record, state *runState) {
		state.Claim = 0
		record.DueAt = time.Time{}
		switch {
		case failure != "":
			state.Status = Failed
			state.Failure = failure
			if state.Guarded {
				state.FailureStep = &failedStep
			}
			state.MessageFailure = badMessage
		case run.park.Name != "":
			state.Status = Waiting
			state.Wait = run.park
			record.DueAt = run.park.Deadline
			if _, ready := signalValue(*state, run.park); ready || inboxReady(*state, run.park) {
				record.DueAt = e.now().UTC()
			}
		default:
			state.Status = Completed
			state.Result = result
		}
	})
}

// invoke distinguishes application failures from a normal suspension and keeps
// application error text and panic values out of persisted state.
func invoke(handle func(*Run, json.RawMessage) (json.RawMessage, error), run *Run, input json.RawMessage) (result json.RawMessage, failure, failedStep string) {
	defer func() {
		if recover() != nil {
			failure = "workflow panicked"
		}
	}()
	result, err := handle(run, input)
	switch {
	case err == nil:
		return result, "", ""
	case errors.Is(err, errSuspended):
		return nil, "", ""
	case errors.Is(err, errStepTimeout):
		failure = "step timeout must be shorter than the worker lease"
	case errors.Is(err, ErrPermanent):
		failure = "step failed permanently"
	case errors.Is(err, ErrAttemptsExhausted):
		failure = "step attempts exhausted"
	case errors.Is(err, ErrReplay):
		failure = "workflow checkpoint replay mismatch"
	case errors.Is(err, errResultEncoding):
		failure = "workflow result could not be stored"
	default:
		failure = "workflow returned an error"
	}
	var step *checkpointFailure
	if errors.As(err, &step) {
		failedStep = step.name
	}
	return nil, failure, failedStep
}

// definition reads the process-local registration without locking user code.
func (e *Engine) definition(name string) definition {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.definitions[name]
}

// load decodes the version owned by the workflow engine.
func (e *Engine) load(ctx context.Context, id string) (Record, runState, error) {
	record, err := e.store.Load(ctx, id)
	if err != nil {
		return Record{}, runState{}, err
	}
	state, err := decodeState(record)
	return record, state, err
}

// decodeState checks the persisted format before interpreting the engine's fields.
func decodeState(record Record) (runState, error) {
	var state runState
	if err := json.Unmarshal(record.State, &state); err != nil {
		// A newer schema can change field types. Read just the version to
		// distinguish a newer record from a corrupt supported record.
		var header struct {
			Version int `json:"version"`
		}
		if json.Unmarshal(record.State, &header) == nil && header.Version > guardedStateVersion {
			return runState{}, ErrStateVersion
		}
		return runState{}, ErrState
	}
	if state.Version > guardedStateVersion {
		return runState{}, ErrStateVersion
	}
	if state.Version < stateVersion {
		return runState{}, ErrState
	}
	return state, nil
}

// persist creates revision one or commits against the revision the caller read.
func (e *Engine) persist(ctx context.Context, record Record, state runState, finishedAt *time.Time) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	var err error
	record.State, err = json.Marshal(state)
	if err != nil {
		return false, err
	}
	record.Revision++
	var committed bool
	retention, hasRetention := e.store.(RetentionStore)
	switch {
	case record.Revision == 1:
		committed, err = e.store.Create(ctx, record)
	case hasRetention && finishedAt != nil:
		committed, err = retention.UpdateFinished(ctx, record, *finishedAt)
	default:
		committed, err = e.store.Update(ctx, record)
	}
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrCommitUnknown, err)
	}
	return committed, nil
}

// change retries a mutation when a concurrent worker or sender changes the run.
func (e *Engine) change(ctx context.Context, id string, mutate func(*Record, *runState) (bool, error)) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		record, state, err := e.load(ctx, id)
		if err != nil {
			return err
		}
		previous, wasPurged, dueAt := state.Status, state.Purged, record.DueAt
		changed, err := mutate(&record, &state)
		if err != nil || !changed {
			return err
		}
		transition := previous != state.Status || wasPurged != state.Purged
		if transition || !dueAt.Equal(record.DueAt) {
			state.DispatchUntil = nil
		}
		var finishedAt *time.Time
		if transition && (terminal(previous) || terminal(state.Status)) {
			at := time.Time{}
			if terminal(state.Status) && !state.Purged {
				at = e.now().UTC()
			}
			finishedAt = &at
		}
		committed, err := e.persist(ctx, record, state, finishedAt)
		if err != nil {
			return err
		}
		if committed {
			if transition {
				e.emit(ctx, record, state, previous)
			}
			return nil
		}
	}
}

// validName bounds identifiers used as durable keys and rejects ambiguous whitespace.
func validName(name string) bool {
	return name != "" && len(name) <= maxNameBytes && strings.TrimSpace(name) == name && utf8.ValidString(name)
}

// decodeValue preserves the distinction between an explicit null and a Go zero value.
// The destination is a non-nil pointer supplied by the caller or by a typed reader.
func decodeValue(raw json.RawMessage, destination any) error {
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) && !valueAllowsNull(destination) {
		return ErrInvalid
	}
	return json.Unmarshal(raw, destination)
}

// valueAllowsNull accepts nullable types and readers with an explicit JSON decoder.
func valueAllowsNull(destination any) bool {
	switch reflect.TypeOf(destination).Elem().Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Interface:
		return true
	default:
		_, explicit := destination.(json.Unmarshaler)
		return explicit
	}
}

// encodeValue applies the same storage limit to inputs, signals, and results.
func encodeValue(value any) (json.RawMessage, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, ErrInvalid
	}
	if len(raw) > maxValueSize {
		return nil, ErrLimit
	}
	return raw, nil
}
