package threadify

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"
)

const (
	CodeWaitTimeout         = "THREADIFY_WAIT_TIMEOUT"
	CodeInvalidWaitResponse = "THREADIFY_INVALID_WAIT_RESPONSE"
	ActionWaitFor           = "waitFor"
	ActionCan               = "can"
)

// RequestError retains identity needed to inspect or retry an uncertain operation.
type RequestError struct {
	Status         int
	Code           string
	Message        string
	RequestID      string
	StepID         string
	InvocationID   string
	IdempotencyKey string
	Response       map[string]any
	Validation     *WaitResult
	Cause          error
}

func (e *RequestError) Error() string { return e.Message }
func (e *RequestError) Unwrap() error { return e.Cause }

type WaitResult struct {
	Decision     string           `json:"decision"`
	ThreadID     string           `json:"threadId"`
	StepName     string           `json:"stepName"`
	StepID       string           `json:"stepId,omitempty"`
	InvocationID string           `json:"invocationId,omitempty"`
	Message      string           `json:"message,omitempty"`
	Violations   []map[string]any `json:"violations,omitempty"`
}

// ReportOptions configures a scoped step's final report.
type ReportOptions struct {
	WaitFor     bool
	Timeout     time.Duration
	ServiceName string
	// Thread supplies creation defaults only for a step addressed by key.
	Thread *ThreadOptions
}
type PermissionGrant struct {
	WaitResult
	thread *ThreadInstance
}

// CanOptions configures Can.
type CanOptions struct {
	// Context is the data the step will be reported with, so `before` rules can judge it.
	Context map[string]any
	// InvocationID reuses a known invocation to get the same reservation back after a crash.
	InvocationID string
	Timeout      time.Duration
}

// WaitForOptions configures WaitFor.
type WaitForOptions struct {
	// StepID waits on this exact event instead of the latest report of the step.
	StepID  string
	Timeout time.Duration
}

func uniqueRequestID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
func waitTimeout(timeout time.Duration) (time.Duration, error) {
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	if timeout < time.Millisecond || timeout > 5*time.Minute {
		return 0, fmt.Errorf("wait timeout must be between 1ms and 5m")
	}
	return timeout, nil
}
func (c *Connection) cancelWait(msg map[string]any, id string) {
	if !asBool(msg["await"]) && !asBool(msg[ActionWaitFor]) {
		return
	}
	if canceller, ok := c.transport.(interface{ CancelRequest(string) }); ok {
		canceller.CancelRequest(id)
		return
	}
	cancelCtx, stop := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer stop()
	_ = c.sendWithContext(cancelCtx, map[string]any{FieldAction: "cancelWait", "targetRequestId": id})
}

func withRequestID(msg map[string]any, id string) map[string]any {
	envelope := make(map[string]any, len(msg)+1)
	maps.Copy(envelope, msg)
	envelope["requestId"] = id
	return envelope
}

func (c *Connection) waitDeadlineError(ctx context.Context, msg map[string]any, id string) error {
	c.cancelWait(msg, id)
	err := ctx.Err()
	code := CodeWaitTimeout
	if errors.Is(err, context.Canceled) {
		code = "THREADIFY_WAIT_CANCELLED"
	}
	message := "Wait ended"
	if err != nil {
		message += ": " + err.Error()
	}
	return &RequestError{Code: code, Message: message, RequestID: id, Cause: err}
}

func (c *Connection) validateCorrelatedResponse(ctx context.Context, msg map[string]any, id string, response map[string]any) (map[string]any, error) {
	// Do not accept an overdue permission when I/O and the timer are both ready.
	if ctx.Err() != nil {
		return nil, c.waitDeadlineError(ctx, msg, id)
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		c.cancelWait(msg, id)
		return nil, &RequestError{Code: CodeWaitTimeout, Message: "Timed out waiting for Engine response", RequestID: id, Cause: context.DeadlineExceeded}
	}
	if asString(response[FieldStatus]) != StatusSuccess {
		return nil, &RequestError{Code: "THREADIFY_REQUEST_FAILED", Message: firstNonEmpty(asString(response[FieldMessage]), "Request failed"), RequestID: id, Response: response}
	}
	return response, nil
}

func (c *Connection) correlatedRequest(ctx context.Context, msg map[string]any, timeout time.Duration) (map[string]any, error) {
	if err := validateContext(ctx); err != nil {
		return nil, err
	}
	timeout, err := waitTimeout(timeout)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	id, err := uniqueRequestID()
	if err != nil {
		return nil, err
	}
	ch := make(chan map[string]any, 1)
	done := c.beginRequest()
	defer done()
	c.pendingRequests.Store(id, ch)
	defer c.pendingRequests.Delete(id)
	if err = c.sendWithContext(ctx, withRequestID(msg, id)); err != nil {
		return nil, &RequestError{Code: "THREADIFY_CONNECTION_ERROR", Message: err.Error(), RequestID: id, Cause: err}
	}
	select {
	case <-ctx.Done():
		return nil, c.waitDeadlineError(ctx, msg, id)
	case <-c.stopCh:
		return nil, &RequestError{Code: "THREADIFY_CONNECTION_CLOSED", Message: "Threadify connection closed; operation outcome may be unknown", RequestID: id}
	case response := <-ch:
		return c.validateCorrelatedResponse(ctx, msg, id, response)
	}
}
func decodeWait(response map[string]any) *WaitResult {
	raw, _ := json.Marshal(response)
	result := &WaitResult{}
	_ = json.Unmarshal(raw, result)
	return result
}
func checkedWait(response map[string]any) (*WaitResult, error) {
	result := decodeWait(response)
	if result.Decision == "" || result.Decision == "pending" {
		return nil, &RequestError{Code: "THREADIFY_SYNC_WAIT_UNSUPPORTED", Message: "Engine did not return a final synchronous wait result"}
	}
	if result.Decision == "timed_out" || result.Decision == StatusCancelled {
		code := CodeWaitTimeout
		cause := context.DeadlineExceeded
		if result.Decision == StatusCancelled {
			code = "THREADIFY_WAIT_CANCELLED"
			cause = context.Canceled
		}
		return nil, &RequestError{Code: code, Message: firstNonEmpty(result.Message, "Wait ended"), StepID: result.StepID, InvocationID: result.InvocationID, Cause: cause}
	}
	return result, nil
}
func checkedValidation(response map[string]any, id string) (*WaitResult, error) {
	result, err := checkedWait(response)
	if err != nil {
		var detail *RequestError
		if errors.As(err, &detail) {
			detail.StepID = id
		}
		return nil, err
	}
	if result.StepID != id {
		return nil, &RequestError{Code: CodeInvalidWaitResponse, Message: "Engine returned a different event", StepID: id}
	}
	if result.Decision != "passed" {
		code := "THREADIFY_VALIDATION_UNAVAILABLE"
		if result.Decision == "violated" {
			code = "THREADIFY_VALIDATION_VIOLATED"
		}
		return nil, &RequestError{Code: code, Message: firstNonEmpty(result.Message, "Validation unavailable"), StepID: id, Validation: result}
	}
	return result, nil
}

func resolveCanRequest(threadID, stepName string, opts *CanOptions) (msg map[string]any, id string, timeout time.Duration, err error) {
	var stepContext map[string]any
	if opts != nil {
		timeout, id, stepContext = opts.Timeout, opts.InvocationID, opts.Context
	}
	timeout, err = waitTimeout(timeout)
	if err != nil {
		return nil, "", 0, err
	}
	if id == "" {
		id, err = uniqueRequestID()
		if err != nil {
			return nil, "", 0, err
		}
	}
	msg = map[string]any{FieldAction: ActionCan, FieldThreadID: threadID, FieldStepName: stepName, "invocationId": id, "await": true, "timeoutMs": int((timeout + time.Millisecond - 1) / time.Millisecond)}
	if len(stepContext) > 0 {
		msg[FieldContext] = stepContext
	}
	return msg, id, timeout, nil
}

func checkedPermission(response map[string]any, id string) (*WaitResult, error) {
	result, err := checkedWait(response)
	if err != nil {
		return nil, err
	}
	if result.Decision != "allowed" {
		return nil, &RequestError{Code: "THREADIFY_PERMISSION_DENIED", Message: firstNonEmpty(result.Message, "Permission denied"), InvocationID: id, Response: response}
	}
	if result.InvocationID != id {
		return nil, &RequestError{Code: CodeInvalidWaitResponse, Message: "Engine returned a different invocation", InvocationID: id}
	}
	return result, nil
}

// Can asks whether stepName may run next. The Engine runs the rulebook's `before`
// rules with opts.Context. When they allow it, the step is reserved for this
// invocation until it's reported or the grant is cancelled, so two callers can't
// act on the same "yes". Any other answer returns THREADIFY_PERMISSION_DENIED.
func (t *ThreadInstance) Can(ctx context.Context, stepName string, opts *CanOptions) (*PermissionGrant, error) {
	if t == nil {
		return nil, fmt.Errorf("ThreadInstance is nil")
	}
	if err := requireNonEmpty("stepName", stepName); err != nil {
		return nil, err
	}
	msg, id, timeout, err := resolveCanRequest(t.ThreadID, stepName, opts)
	if err != nil {
		return nil, err
	}
	response, err := t.conn.correlatedRequest(ctx, msg, timeout)
	if err != nil {
		var detail *RequestError
		if errors.As(err, &detail) {
			detail.InvocationID = id
		}
		return nil, err
	}
	result, err := checkedPermission(response, id)
	if err != nil {
		return nil, err
	}
	grant := &PermissionGrant{WaitResult: *result, thread: t}
	t.runtime().invocationGrants.Store(stepName, grant)
	return grant, nil
}

// WaitFor waits until stepName has happened and been judged correct: it
// succeeded and every rule on it passed. Without opts.StepID it waits on the
// latest report of the step from any service; with it, on that exact event.
// It returns THREADIFY_VALIDATION_VIOLATED, THREADIFY_STEP_FAILED or
// THREADIFY_VALIDATION_UNAVAILABLE when the step isn't correct.
func (t *ThreadInstance) WaitFor(ctx context.Context, stepName string, opts *WaitForOptions) (*WaitResult, error) {
	if t == nil {
		return nil, fmt.Errorf("ThreadInstance is nil")
	}
	if err := requireNonEmpty("stepName", stepName); err != nil {
		return nil, err
	}
	var timeout time.Duration
	var stepID string
	if opts != nil {
		timeout, stepID = opts.Timeout, opts.StepID
	}
	timeout, err := waitTimeout(timeout)
	if err != nil {
		return nil, err
	}
	msg := map[string]any{FieldAction: ActionWaitFor, FieldThreadID: t.ThreadID, FieldStepName: stepName, "await": true, "timeoutMs": int((timeout + time.Millisecond - 1) / time.Millisecond)}
	if stepID != "" {
		msg[FieldStepID] = stepID
	}
	response, err := t.conn.correlatedRequest(ctx, msg, timeout)
	if err != nil {
		var detail *RequestError
		if errors.As(err, &detail) {
			detail.StepID = stepID
		}
		return nil, err
	}
	return checkedOutcome(response, stepID)
}

// checkedOutcome accepts a step only when it succeeded and every rule on it passed.
func checkedOutcome(response map[string]any, stepID string) (*WaitResult, error) {
	result, err := checkedWait(response)
	if err != nil {
		var detail *RequestError
		if errors.As(err, &detail) && detail.StepID == "" {
			detail.StepID = stepID
		}
		return nil, err
	}
	if stepID != "" && result.StepID != stepID {
		return nil, &RequestError{Code: CodeInvalidWaitResponse, Message: "Engine returned a different event", StepID: stepID}
	}
	switch result.Decision {
	case "passed":
		return result, nil
	case "violated":
		return nil, &RequestError{Code: "THREADIFY_VALIDATION_VIOLATED", Message: firstNonEmpty(result.Message, "Step broke a rule"), StepID: result.StepID, Validation: result}
	case "failed":
		return nil, &RequestError{Code: "THREADIFY_STEP_FAILED", Message: firstNonEmpty(result.Message, "Step failed"), StepID: result.StepID, Validation: result}
	default:
		return nil, &RequestError{Code: "THREADIFY_VALIDATION_UNAVAILABLE", Message: firstNonEmpty(result.Message, "Validation unavailable"), StepID: result.StepID, Validation: result}
	}
}
func (g *PermissionGrant) Cancel(ctx context.Context) (*WaitResult, error) {
	if g == nil || g.thread == nil {
		return nil, fmt.Errorf("PermissionGrant is nil")
	}
	response, err := g.thread.conn.correlatedRequest(ctx, map[string]any{FieldAction: ActionCan, FieldThreadID: g.ThreadID, FieldStepName: g.StepName, "invocationId": g.InvocationID, "cancel": true}, 10*time.Second)
	if err != nil {
		return nil, err
	}
	result := decodeWait(response)
	if result.Decision != StatusCancelled || result.InvocationID != g.InvocationID {
		return nil, &RequestError{Code: "THREADIFY_PERMISSION_DENIED", Message: "Engine did not cancel this invocation", Response: response}
	}
	g.thread.runtime().invocationGrants.CompareAndDelete(g.StepName, g)
	return result, nil
}

func httpRequestError(status int, message string) *RequestError {
	code := "THREADIFY_HTTP_ERROR"
	switch status {
	case 429:
		code = "THREADIFY_ALLOWANCE_EXCEEDED"
	case 503:
		code = "THREADIFY_LICENSE_UNAVAILABLE"
	}
	return &RequestError{Code: code, Message: message, Status: status}
}
