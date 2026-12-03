package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
)

// StepInfo identifies the current callback. Attempt counts from one and can
// repeat after a worker exits before writing its checkpoint or an operator
// retries the run. Key stays the same across those cases.
type StepInfo struct {
	RunID   string
	Name    string
	Attempt int
	Key     string
}

type stepInfoKey struct{}

// CurrentStep returns metadata in a Run.Do or Step callback's context. Use Key
// as the idempotency key for external writes within a store. When multiple
// stores share an external system, namespace the key by application or store.
func CurrentStep(ctx context.Context) (StepInfo, bool) {
	info, ok := ctx.Value(stepInfoKey{}).(StepInfo)
	return info, ok
}

// newStepInfo hashes a length-prefixed ID so arbitrary names remain unambiguous.
func newStepInfo(id, name string, attempt int) StepInfo {
	key := sha256.Sum256([]byte(strconv.Itoa(len(id)) + ":" + id + name))
	return StepInfo{RunID: id, Name: name, Attempt: attempt, Key: hex.EncodeToString(key[:])}
}
