package threadify

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
)

// StepContext carries the caller's context. Its methods only update the
// current report in memory. Finish all child work before the callback returns.
type StepContext struct {
	context.Context
	mu                           sync.Mutex
	child, closed                bool
	status, manualIdempotencyKey string
	invocationID                 string
	started, finished            time.Time
	context                      map[string]string
	privateKeys                  map[string]struct{}
	metadata                     map[string]any
	subSteps                     []map[string]any
	err                          error
}

func newStepContext(parent context.Context, child bool) *StepContext {
	return &StepContext{Context: parent, child: child, started: time.Now(), status: StatusSuccess, context: make(map[string]string)}
}

// Success sets an optional success message or metadata map.
func (s *StepContext) Success(messageOrData ...any) { s.mark(StatusSuccess, messageOrData) }

// Failed marks an expected business failure without interrupting the callback.
func (s *StepContext) Failed(messageOrData ...any) { s.mark(StatusFailed, messageOrData) }

// Error marks an error with explicit details, for example when importing a span.
func (s *StepContext) Error(messageOrData ...any) { s.mark(StatusError, messageOrData) }

func (s *StepContext) mark(status string, details []any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.err != nil {
		return
	}
	s.status = status
	s.metadata = nil
	if len(details) == 0 {
		return
	}
	if len(details) > 1 {
		s.err = fmt.Errorf("expected at most one step message or metadata map")
		return
	}
	switch value := details[0].(type) {
	case string:
		if value != "" {
			s.metadata = map[string]any{FieldMessage: value}
		}
	case map[string]any:
		s.metadata = maps.Clone(value)
	case nil:
	default:
		s.err = fmt.Errorf("step details must be a string or map[string]any")
	}
}

// AddContext merges fields for rules and metrics. Pass true to mark keys private (tokenized by the Engine before storage).
func (s *StepContext) AddContext(data map[string]any, isPrivate ...bool) {
	fields := mapStringValues(data)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.err != nil {
		return
	}
	if len(isPrivate) > 1 {
		s.err = fmt.Errorf("expected at most one private flag")
		return
	}
	priv := len(isPrivate) == 1 && isPrivate[0]
	for k, v := range fields {
		s.context[k] = v
		if priv {
			if s.privateKeys == nil {
				s.privateKeys = make(map[string]struct{}, len(fields))
			}
			s.privateKeys[k] = struct{}{}
		} else {
			delete(s.privateKeys, k)
		}
	}
}

// AddPrivateContext merges fields and marks their keys private for Engine tokenization.
func (s *StepContext) AddPrivateContext(data map[string]any) { s.AddContext(data, true) }

func (s *StepContext) mergedMetadata() map[string]any {
	pks := s.privateKeyList()
	if len(s.metadata) == 0 && len(pks) == 0 {
		return nil
	}
	meta := maps.Clone(s.metadata)
	if meta == nil {
		meta = make(map[string]any, 1)
	}
	if len(pks) > 0 {
		meta["privateKeys"] = pks
	}
	return meta
}

func (s *StepContext) privateKeyList() []string {
	if len(s.privateKeys) == 0 {
		return nil
	}
	out := make([]string, 0, len(s.privateKeys))
	for k := range s.privateKeys {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// IdempotencyKey overrides the parent's automatic deduplication key.
func (s *StepContext) IdempotencyKey(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.err != nil {
		return
	}
	if s.child {
		s.err = fmt.Errorf("sub-steps cannot set an idempotency key")
		return
	}
	if strings.TrimSpace(key) == "" {
		s.err = fmt.Errorf("idempotency key must be a non-empty string")
		return
	}
	s.manualIdempotencyKey = key
}

// RecordedTimes preserves original timestamps when importing completed work.
func (s *StepContext) RecordedTimes(start, end time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if !start.IsZero() {
		s.started = start
	}
	if !end.IsZero() {
		s.finished = end
	}
}

// SubStep includes an already completed detail in the parent report.
func (s *StepContext) SubStep(name string, data map[string]any, status ...string) {
	st := StatusSuccess
	if len(status) > 0 && status[0] != "" {
		st = status[0]
	}
	s.appendChild(name, data, st, time.Now())
}

// SubStepAt includes a completed span event at its original timestamp.
func (s *StepContext) SubStepAt(name string, data map[string]any, at time.Time) {
	if at.IsZero() {
		at = time.Now()
	}
	s.appendChild(name, data, StatusSuccess, at)
}

func (s *StepContext) appendChild(name string, data map[string]any, status string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.err != nil {
		return
	}
	switch {
	case s.child:
		s.err = fmt.Errorf("sub-steps cannot be nested")
	case strings.TrimSpace(name) == "":
		s.err = fmt.Errorf("sub-step name must be a non-empty string")
	case status != StatusSuccess && status != StatusFailed:
		s.err = fmt.Errorf("sub-step status must be either %q or %q", StatusSuccess, StatusFailed)
	default:
		s.subSteps = append(s.subSteps, map[string]any{
			FieldName: name, FieldStatus: status, FieldPayload: data,
			FieldRecordedAt: at.UTC().Format(time.RFC3339Nano),
		})
	}
}

// Step runs one child operation. It records a local sub-step, with its own
// duration and outcome. A handled child error does not fail the parent.
func (s *StepContext) Step(name string, fn func(*StepContext) error) (err error) {
	if s.child {
		return fmt.Errorf("sub-steps cannot be nested")
	}
	if err := validateCallback(s.Context, name, fn); err != nil {
		return err
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return fmt.Errorf("step callback has ended")
	}
	child := newStepContext(s.Context, true)
	defer func() {
		p := recover()
		child.finish(err != nil || p != nil)
		if err == nil {
			err = child.err
		}
		s.recordChild(name, child)
		if p != nil {
			panic(p)
		}
	}()
	return fn(child)
}

func (s *StepContext) recordChild(name string, child *StepContext) {
	payload := map[string]any{"duration": child.finished.Sub(child.started).Milliseconds()}
	if len(child.context) > 0 {
		payload[FieldContext] = child.context
	}
	if pks := child.privateKeyList(); len(pks) > 0 {
		payload["privateKeys"] = pks
	}
	if text := asString(child.metadata[FieldMessage]); text != "" {
		payload[FieldMessage] = text
	}
	status := child.status
	if status == StatusError || child.err != nil {
		status = StatusFailed
	}
	s.appendChild(strings.TrimSpace(name), payload, status, child.finished)
}

func (s *StepContext) finish(errored bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if s.finished.IsZero() {
		s.finished = time.Now()
	}
	if errored {
		if s.status == StatusSuccess {
			s.metadata = nil
		}
		if s.metadata == nil {
			s.metadata = make(map[string]any)
		}
		if asString(s.metadata[FieldMessage]) == "" {
			s.metadata[FieldMessage] = "Operation errored"
		}
		s.status = StatusError
	}
}

func (s *StepContext) generateIdempotencyKey(name string) string {
	// encoding/json sorts map keys. Preserve the established FNV-1a hash
	// over the step name followed by the compact JSON context.
	data, _ := json.Marshal(s.context)
	h := fnv.New32a()
	_, _ = h.Write([]byte(name))
	_, _ = h.Write(data)
	return fmt.Sprintf("%08x", h.Sum32())
}
