package threadify

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Step describes work to run. Each execution gets a fresh StepContext.
type Step struct {
	conn      *Connection
	thread    *ThreadInstance
	threadKey string
	threadID  string
	name      string
	opts      ReportOptions
	err       error
}

// Step prepares a step on an existing thread, claiming a matching Can grant when Run begins.
func (t *ThreadInstance) Step(name string) *Step {
	if t == nil {
		return &Step{err: fmt.Errorf("ThreadInstance is nil")}
	}
	return &Step{conn: t.conn, thread: t, threadID: t.ThreadID, name: strings.TrimSpace(name)}
}

// Step creates or resumes a thread by application key in the final report.
// The SDK never resolves or joins the thread before the callback runs.
func (c *Connection) Step(threadKey, name string) *Step {
	key, err := normalizeThreadKey(threadKey)
	return &Step{conn: c, threadKey: key, name: strings.TrimSpace(name), err: err}
}

// StepByID targets an existing internal thread ID. It cannot create a thread.
func (c *Connection) StepByID(threadID, name string) *Step {
	return &Step{conn: c, threadID: strings.TrimSpace(threadID), name: strings.TrimSpace(name)}
}

// WithOptions configures a copy without changing the original step.
func (s *Step) WithOptions(options ReportOptions) *Step {
	if s == nil {
		return nil
	}
	configured := *s
	configured.opts = options
	return &configured
}

// Run executes fn and sends one final report. Returning an error or panicking
// reports an error and propagates the original failure to the caller.
func (s *Step) Run(parent context.Context, fn func(*StepContext) error) error {
	_, err := s.RunWithResult(parent, fn)
	return err
}

// RunStep keeps the callback's typed result local to the caller.
func RunStep[T any](parent context.Context, thread *ThreadInstance, name string, fn func(*StepContext) (T, error)) (T, error) {
	return RunStepAs(parent, thread.Step(name), fn)
}

// RunStepAs runs a prepared step, including a connection-level step, and
// returns the callback value even if the final report fails.
func RunStepAs[T any](parent context.Context, step *Step, fn func(*StepContext) (T, error)) (value T, err error) {
	if fn == nil {
		return value, fmt.Errorf("step requires a callback")
	}
	err = step.Run(parent, func(ctx *StepContext) error {
		var workErr error
		value, workErr = fn(ctx)
		return workErr
	})
	return value, err
}

func (s *Step) validate(parent context.Context, fn func(*StepContext) error) (time.Duration, error) {
	if err := validateCallback(parent, s.name, fn); err != nil {
		return 0, err
	}
	if err := s.validateTarget(); err != nil {
		return 0, err
	}
	if err := validateReportOptions(s.opts); err != nil {
		return 0, err
	}
	return waitTimeout(s.reportTimeout())
}

func (s *Step) validateTarget() error {
	if s.err != nil {
		return s.err
	}
	if s.conn == nil || !s.conn.IsConnected() {
		return fmt.Errorf("not connected. Call Connect() first")
	}
	if s.threadKey != "" {
		return nil
	}
	if err := requireNonEmpty(FieldThreadID, s.threadID); err != nil {
		return err
	}
	if s.opts.Thread != nil {
		return fmt.Errorf("thread options require threadKey")
	}
	return nil
}

func (s *Step) reportTimeout() time.Duration {
	if s.opts.Timeout == 0 && !s.opts.WaitFor && s.threadKey == "" {
		return s.conn.requestTimeout
	}
	return s.opts.Timeout
}

func validateReportOptions(opts ReportOptions) error {
	if opts.ServiceName != "" && strings.TrimSpace(opts.ServiceName) == "" {
		return fmt.Errorf("service name must be a non-empty string")
	}
	if opts.Thread == nil {
		return nil
	}
	t := opts.Thread
	for _, field := range []string{t.ServiceName, t.Rulebook, t.Label, t.Role} {
		if field != "" && strings.TrimSpace(field) == "" {
			return fmt.Errorf("thread defaults cannot contain blank labels, rulebooks, service names or roles")
		}
	}
	_, err := resolveThreadOptions([]ThreadOptions{*t})
	return err
}

func validateCallback(parent context.Context, name string, fn func(*StepContext) error) error {
	if err := validateContext(parent); err != nil {
		return err
	}
	if err := requireNonEmpty(FieldStepName, name); err != nil {
		return err
	}
	if fn == nil {
		return fmt.Errorf("step requires a callback")
	}
	return nil
}

// StepReportError distinguishes a delivery or validation failure from a
// callback error. Use errors.As to inspect the wrapped RequestError.
type StepReportError struct{ Err error }

func (e *StepReportError) Error() string { return "report step: " + e.Err.Error() }
func (e *StepReportError) Unwrap() error { return e.Err }

// RunWithResult is Run with the Engine's acknowledgement and optional validation.
// The report is attempted on exit, including error and panic paths.
func (s *Step) RunWithResult(parent context.Context, fn func(*StepContext) error) (result *StepResult, err error) {
	if s == nil {
		return nil, fmt.Errorf("step is nil")
	}
	timeout, err := s.validate(parent, fn)
	if err != nil {
		return nil, err
	}
	done := s.conn.beginRequest()
	defer done()
	sc := newStepContext(parent, false)
	sc.invocationID = s.consumeInvocation()
	defer func() {
		p := recover()
		sc.finish(err != nil || p != nil)
		// Cancellation during work should not discard its outcome. Give the
		// single reporting attempt its usual bounded timeout in this case.
		if parent.Err() != nil {
			parent = context.WithoutCancel(parent)
		}
		var reportErr error
		result, reportErr = s.report(parent, sc, timeout)
		if p != nil {
			panic(p)
		}
		if reportErr != nil {
			failed := &StepReportError{Err: reportErr}
			if err == nil {
				err = failed
			} else {
				err = errors.Join(err, failed)
			}
		}
	}()
	return nil, fn(sc)
}
