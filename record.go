package threadify

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// DefaultCloseTimeout bounds how long Close waits for requests already sent.
const DefaultCloseTimeout = 5 * time.Second

// closeQuietPeriod is how long nothing may be in flight before Shutdown
// proceeds. It lets a goroutine that just got a Thread reply start its step.
const closeQuietPeriod = 5 * time.Millisecond

// CodeUnsupportedEngine marks an Engine that cannot record steps by thread key.
const CodeUnsupportedEngine = "THREADIFY_UNSUPPORTED_ENGINE"

type duplicateError struct{ Message string }

func (e *duplicateError) Error() string { return e.Message }

// IsDuplicateError checks for duplicate acknowledgements, including wrapped errors.
func IsDuplicateError(err error) bool {
	var dup *duplicateError
	return errors.As(err, &dup)
}

// report sends the completed scope exactly once. The key and ID paths share
// the same transport and validation, without creating a thread in advance.
func (s *Step) report(parent context.Context, sc *StepContext, timeout time.Duration) (*StepResult, error) {
	if sc.err != nil {
		return nil, sc.err
	}
	event := s.buildEvent(sc, timeout)
	key := asString(event[FieldIdempotencyKey])
	stamp := asString(event[FieldFinishedAt])
	resp, err := s.conn.correlatedRequest(parent, event, timeout)
	var result *StepResult
	if err != nil {
		result, err = handleRecordError(err, s.threadKey, s.name, sc.status, key, stamp, s.opts.WaitFor)
	} else {
		result, err = buildRecordResult(resp, s.threadKey, s.name, sc.status, key, stamp, s.opts.WaitFor)
	}
	var requestErr *RequestError
	if errors.As(err, &requestErr) {
		requestErr.IdempotencyKey = key
		requestErr.InvocationID = asString(event["invocationId"])
	}
	if result != nil && s.threadID != "" {
		result.ThreadID = s.threadID
	}
	return result, err
}

func (s *Step) buildEvent(sc *StepContext, timeout time.Duration) map[string]any {
	event := map[string]any{
		FieldAction:     ActionRecordThreadEvent,
		FieldStepName:   s.name,
		FieldService:    firstNonEmpty(s.opts.ServiceName, s.conn.serviceName),
		FieldStartedAt:  sc.started.UTC().Format(time.RFC3339Nano),
		FieldFinishedAt: sc.finished.UTC().Format(time.RFC3339Nano),
		FieldStatus:     sc.status,
		FieldContext:    sc.context,
	}
	if s.threadKey != "" {
		event["threadKey"] = s.threadKey
		if defaults := s.opts.Thread; defaults != nil {
			event["thread"] = buildRecordThreadFields(defaults)
			event[FieldService] = firstNonEmpty(s.opts.ServiceName, defaults.ServiceName, s.conn.serviceName)
		}
	} else {
		event[FieldThreadID] = s.threadID
	}
	if meta := sc.mergedMetadata(); len(meta) > 0 {
		event[FieldMetadata] = meta
	}
	if len(sc.subSteps) > 0 {
		event[FieldSubSteps] = sc.subSteps
	}
	if s.opts.WaitFor {
		event[ActionWaitFor] = true
		event["timeoutMs"] = int((timeout + time.Millisecond - 1) / time.Millisecond)
	}
	if sc.invocationID != "" {
		event["invocationId"] = sc.invocationID
	}
	key := firstNonEmpty(sc.manualIdempotencyKey, sc.invocationID)
	if key == "" {
		key = sc.generateIdempotencyKey(s.name)
	}
	event[FieldIdempotencyKey] = key
	return event
}

func (s *Step) consumeInvocation() string {
	thread := s.thread
	if s.threadKey != "" {
		if existing, ok := s.conn.threadsByKey.Load(s.threadKey); ok {
			thread = existing.(*ThreadInstance)
		}
	}
	if thread == nil && s.threadID != "" {
		if existing, ok := s.conn.threads.Load(s.threadID); ok {
			thread = existing.(*ThreadInstance)
		}
	}
	if thread != nil {
		if grant, ok := thread.runtime().invocationGrants.LoadAndDelete(s.name); ok {
			return grant.(*PermissionGrant).InvocationID
		}
	}
	return ""
}

func buildRecordThreadFields(opts *ThreadOptions) map[string]any {
	thread := map[string]any{}
	if opts.Label != "" {
		thread["label"] = opts.Label
	}
	if opts.Rulebook != "" {
		thread[FieldRulebookName] = opts.Rulebook
	}
	if opts.Role != "" {
		thread[FieldRole] = opts.Role
	}
	if opts.Refs != nil {
		thread[FieldRefs] = opts.Refs
	}
	if opts.Tags != nil {
		thread[FieldTags] = opts.Tags
	}
	return thread
}

func handleRecordError(err error, threadKey, stepName, status, key, timestamp string, waitFor bool) (*StepResult, error) {
	var requestErr *RequestError
	if errors.As(err, &requestErr) {
		if asBool(requestErr.Response[FieldIsDuplicate]) && !waitFor {
			return &StepResult{
				StepName:       stepName,
				ThreadID:       asString(requestErr.Response[FieldThreadID]),
				ThreadKey:      threadKey,
				Status:         status,
				IdempotencyKey: key,
				Timestamp:      timestamp,
				Duplicate:      true,
			}, &duplicateError{Message: requestErr.Message}
		}
		if threadKey != "" && asString(requestErr.Response[FieldMessage]) == "Thread ID is required" {
			requestErr.Code = CodeUnsupportedEngine
			requestErr.Message = "This Engine does not support steps addressed by thread key"
		}
	}
	return nil, err
}

func buildRecordResult(resp map[string]any, threadKey, stepName, status, key, timestamp string, waitFor bool) (*StepResult, error) {
	var validation *WaitResult
	if waitFor {
		id := asString(resp[FieldStepID])
		if id == "" {
			return nil, &RequestError{Code: CodeInvalidWaitResponse, Message: "Engine did not return an event ID"}
		}
		var err error
		if validation, err = checkedValidation(asMap(resp["validation"]), id); err != nil {
			return nil, err
		}
	}
	return &StepResult{
		StepID:         asString(resp[FieldStepID]),
		Validation:     validation,
		StepName:       stepName,
		ThreadID:       asString(resp[FieldThreadID]),
		ThreadKey:      threadKey,
		Status:         status,
		IdempotencyKey: key,
		Timestamp:      timestamp,
	}, nil
}

// beginRequest counts an operation that awaits an Engine reply. Call the
// returned function when the reply arrives or the operation fails.
func (c *Connection) beginRequest() func() {
	c.inFlight.Add(1)
	return func() { c.inFlight.Add(-1) }
}

// Shutdown closes the connection after requests already sent have their
// replies, or when ctx ends, whichever comes first. It waits for a short quiet
// period too, so a goroutine that just got a Thread reply can send its step.
func (c *Connection) Shutdown(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is required")
	}
	if c.jobRunner != nil && c.jobRunner.hasJobs() {
		c.jobRunner.drain(ctx)
	}
	c.drain(ctx)
	return c.closeNowContext(ctx)
}

func (c *Connection) drain(ctx context.Context) {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	var idleSince time.Time
	for c.IsConnected() {
		if c.inFlight.Load() == 0 {
			if idleSince.IsZero() {
				idleSince = time.Now()
			} else if time.Since(idleSince) >= closeQuietPeriod {
				return
			}
		} else {
			idleSince = time.Time{}
		}
		select {
		case <-ctx.Done():
			return
		case <-c.stopCh:
			return
		case <-ticker.C:
		}
	}
}
