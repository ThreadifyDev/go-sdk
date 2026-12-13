package threadify

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// DefaultCloseTimeout bounds how long Close waits for requests already sent.
const DefaultCloseTimeout = 5 * time.Second

// closeQuietPeriod is how long nothing may be in flight before Shutdown
// proceeds. It lets a goroutine that just got a Thread reply start its step.
const closeQuietPeriod = 5 * time.Millisecond

// CodeUnsupportedEngine marks an Engine that cannot record steps by thread key.
const CodeUnsupportedEngine = "THREADIFY_UNSUPPORTED_ENGINE"

// RecordThreadOptions are creation defaults for Record. Resuming an existing
// thread keeps its stored metadata; a conflicting rulebook is rejected.
type RecordThreadOptions struct {
	Label    string
	Rulebook string
	Role     string
	Refs     map[string]string
	Tags     []string
}

// RecordOptions configures Connection.Record.
type RecordOptions struct {
	// Status is StatusSuccess (default), StatusFailed or StatusError.
	Status string
	// Context values are sent as strings.
	Context map[string]any
	// Message is a string or map, as for ThreadStep.Success.
	Message any
	// IdempotencyKey defaults to a hash of the step name and context.
	IdempotencyKey string
	// ServiceName defaults to the connection's service name.
	ServiceName string
	Thread      RecordThreadOptions
	// WaitFor waits for validation, as ReportOptions.WaitFor does.
	WaitFor bool
	// Timeout bounds the Engine response (default 10s, at most 5m).
	Timeout time.Duration
}

// Record creates or resumes the thread for threadKey and records one step on
// it in a single message. A thread can never be left without the step that
// caused it, for example when the process closes between Thread and Step.
// Use it when nothing else needs the thread handle.
//
// Like ThreadStep.Success, a duplicate returns both a result with Duplicate
// set and an error for which IsDuplicateError is true.
type recordParams struct {
	threadKey string
	stepName  string
	status    string
	opts      RecordOptions
	timeout   time.Duration
}

func (c *Connection) Record(ctx context.Context, threadKey, stepName string, options ...RecordOptions) (*StepResult, error) {
	params, err := c.validateRecordArgs(ctx, threadKey, stepName, options)
	if err != nil {
		return nil, err
	}
	event, err := c.buildRecordEvent(params)
	if err != nil {
		return nil, err
	}

	key := asString(event[FieldIdempotencyKey])
	timestamp := firstNonEmpty(asString(event[FieldFinishedAt]), asString(event[FieldStartedAt]))
	resp, err := c.correlatedRequest(ctx, event, params.timeout)
	if err != nil {
		return handleRecordError(err, params.threadKey, params.stepName, params.status, key, timestamp, params.opts.WaitFor)
	}
	return buildRecordResult(resp, params.threadKey, params.stepName, params.status, key, timestamp, params.opts.WaitFor)
}

func (c *Connection) validateRecordArgs(ctx context.Context, threadKey, stepName string, options []RecordOptions) (*recordParams, error) {
	if err := validateContext(ctx); err != nil {
		return nil, err
	}
	threadKey, err := normalizeThreadKey(threadKey)
	if err != nil {
		return nil, err
	}
	stepName = strings.TrimSpace(stepName)
	if stepName == "" {
		return nil, fmt.Errorf("stepName must be a non-empty string")
	}
	if len(options) > 1 {
		return nil, fmt.Errorf("Record accepts at most one RecordOptions value")
	}
	var opts RecordOptions
	if len(options) == 1 {
		opts = options[0]
	}
	status := firstNonEmpty(opts.Status, StatusSuccess)
	if status != StatusSuccess && status != StatusFailed && status != StatusError {
		return nil, fmt.Errorf("status must be %q, %q or %q", StatusSuccess, StatusFailed, StatusError)
	}
	if _, err := resolveThreadOptions([]ThreadOptions{{Refs: opts.Thread.Refs, Tags: opts.Thread.Tags}}); err != nil {
		return nil, err
	}
	timeout, err := waitTimeout(opts.Timeout)
	if err != nil {
		return nil, err
	}
	if !c.IsConnected() {
		return nil, fmt.Errorf("not connected. Call Connect() first")
	}
	return &recordParams{
		threadKey: threadKey,
		stepName:  stepName,
		status:    status,
		opts:      opts,
		timeout:   timeout,
	}, nil
}

func (c *Connection) buildRecordEvent(p *recordParams) (map[string]any, error) {
	// Build the event exactly as thread.Step(...).Success() would.
	step := newThreadStep(p.stepName, newThreadInstance(c, "", "", "", "", nil), firstNonEmpty(p.opts.ServiceName, c.serviceName))
	if p.opts.Context != nil {
		step.AddContext(p.opts.Context)
	}
	if p.opts.IdempotencyKey != "" {
		step.IdempotencyKey(p.opts.IdempotencyKey)
	}
	if step.err != nil {
		return nil, step.err
	}
	var messageOrData []any
	if p.opts.Message != nil {
		messageOrData = append(messageOrData, p.opts.Message)
	}
	if err := step.prepareReport(p.status, messageOrData...); err != nil {
		return nil, err
	}
	event := make(map[string]any, len(step.event)+4)
	for k, v := range step.event {
		if k != FieldThreadID {
			event[k] = v
		}
	}
	event["threadKey"] = p.threadKey
	if thread := buildRecordThreadFields(&p.opts.Thread); len(thread) > 0 {
		event["thread"] = thread
	}
	if p.opts.WaitFor {
		event["waitFor"] = true
		event["timeoutMs"] = int((p.timeout + time.Millisecond - 1) / time.Millisecond)
	}
	return event, nil
}

func buildRecordThreadFields(opts *RecordThreadOptions) map[string]any {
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
		requestErr.IdempotencyKey = key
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
		if asString(requestErr.Response[FieldMessage]) == "Thread ID is required" {
			requestErr.Code = CodeUnsupportedEngine
			requestErr.Message = "This Engine does not accept threadKey on steps; upgrade the Engine or use Thread then Step"
		}
	}
	return nil, fmt.Errorf("record step: %w", err)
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
