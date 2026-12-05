package workflow

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
)

type messageKey struct {
	kind CheckpointKind
	name string
}

// MessageSchema describes a typed signal or inbox accepted by an embedded definition.
type MessageSchema struct {
	key     messageKey
	payload reflect.Type
}

// RegisterMessages configures ingress validation for a definition on this engine.
// Register every accepted signal and inbox before serving requests. Engines with
// no schemas for a definition accept messages under its existing contract.
// Producers can register schemas without registering a workflow handler.
// New null deliveries require a nullable type or an explicit JSON decoder.
func (e *Engine) RegisterMessages(definition string, schemas ...MessageSchema) error {
	if !validName(definition) || len(schemas) == 0 {
		return ErrInvalid
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	current := e.messages[definition]
	next := make(map[messageKey]MessageSchema, len(current)+len(schemas))
	for key, schema := range current {
		next[key] = schema
	}
	for _, schema := range schemas {
		if schema.payload == nil || !validName(schema.key.name) {
			return ErrInvalid
		}
		if existing := next[schema.key]; existing.payload != nil && existing.payload != schema.payload {
			return ErrConflict
		}
		next[schema.key] = schema
	}
	if e.messages == nil {
		e.messages = make(map[string]map[messageKey]MessageSchema)
	}
	e.messages[definition] = next
	return nil
}

// validateMessage checks a first delivery against the engine's local ingress contract.
func (e *Engine) validateMessage(definition string, kind CheckpointKind, name string, raw json.RawMessage) error {
	e.mu.RLock()
	schemas := e.messages[definition]
	schema := schemas[messageKey{kind: kind, name: name}]
	e.mu.RUnlock()
	if schemas == nil {
		return nil
	}
	if schema.payload == nil {
		return fmt.Errorf("%w: unregistered %s %q", ErrInvalid, kind, name)
	}
	if err := decodeMessage(raw, reflect.New(schema.payload).Interface()); err != nil {
		return fmt.Errorf("%w: incompatible payload for %s %q", ErrInvalid, kind, name)
	}
	return nil
}

// decodeMessage applies the same payload contract to ingress and saved deliveries.
func decodeMessage(raw json.RawMessage, destination any) error {
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) &&
		!messageAllowsNull(reflect.TypeOf(destination).Elem(), destination) {
		return ErrInvalid
	}
	return json.Unmarshal(raw, destination)
}

// messageAllowsNull preserves intentional null values without letting plain
// scalar or struct destinations silently keep their zero value.
func messageAllowsNull(payload reflect.Type, value any) bool {
	switch payload.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Interface:
		return true
	default:
		_, explicit := value.(json.Unmarshaler)
		return explicit
	}
}

// MessageFailure identifies an incompatible saved message without exposing its payload.
type MessageFailure struct {
	Kind       CheckpointKind `json:"kind"`
	Name       string         `json:"name"`
	Checkpoint string         `json:"checkpoint"`
	MessageID  string         `json:"message_id,omitempty"`
}

// messageMismatch records where a replay failed so operators can locate the original delivery.
func (r *Run) messageMismatch(message MessageFailure) error {
	r.badMessage = &message
	return r.replayMismatch(message.Checkpoint, ErrState)
}
