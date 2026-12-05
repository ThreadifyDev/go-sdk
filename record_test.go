package threadify

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"
)

// engineTransport answers each request from its own goroutine, like the Engine.
// A nil reply means the Engine stays silent.
type engineTransport struct {
	mu      sync.Mutex
	sent    []map[string]any
	in      chan map[string]any
	closed  bool
	respond func(map[string]any) map[string]any
}

func (e *engineTransport) Send(msg map[string]any) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return fmt.Errorf("connection closed")
	}
	e.sent = append(e.sent, msg)
	e.mu.Unlock()
	if asString(msg[FieldAction]) == "connect" {
		return nil
	}
	body := e.respond(msg)
	if body == nil {
		return nil
	}
	reply := map[string]any{FieldAction: msg[FieldAction], FieldStatus: StatusSuccess}
	for k, v := range body {
		reply[k] = v
	}
	if id, ok := msg["requestId"]; ok {
		reply["requestId"] = id
	}
	go func() {
		time.Sleep(time.Millisecond)
		e.mu.Lock()
		defer e.mu.Unlock()
		if !e.closed {
			e.in <- reply
		}
	}()
	return nil
}

func (e *engineTransport) Recv() (map[string]any, error) {
	msg, ok := <-e.in
	if !ok {
		return nil, fmt.Errorf("connection closed")
	}
	return msg, nil
}

func (e *engineTransport) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.closed {
		e.closed = true
		close(e.in)
	}
	return nil
}

func (e *engineTransport) actions() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []string
	for _, m := range e.sent {
		if a := asString(m[FieldAction]); a != "connect" {
			out = append(out, a)
		}
	}
	return out
}

func (e *engineTransport) last() map[string]any {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.sent[len(e.sent)-1]
}

type engineDialer struct{ t *engineTransport }

func (d engineDialer) Dial(context.Context, string) (Transport, error) { return d.t, nil }

func connectEngine(t *testing.T, respond func(map[string]any) map[string]any) (*Connection, *engineTransport) {
	t.Helper()
	et := &engineTransport{in: make(chan map[string]any, 100), respond: respond}
	et.in <- map[string]any{FieldAction: "connect", FieldStatus: StatusSuccess}
	conn, err := Connect(context.Background(), "https://engine.test", "key", WithServiceName("minion-focus"), WithDialer(engineDialer{et}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.closeNow() })
	return conn, et
}

func TestRecordSendsThreadKeyAndStepInOneMessage(t *testing.T) {
	conn, et := connectEngine(t, func(q map[string]any) map[string]any {
		return map[string]any{FieldThreadID: "thread-1", "threadKey": q["threadKey"], FieldStepID: "step-1"}
	})
	result, err := conn.Record(context.Background(), " minion-focus:start ", "start", RecordOptions{
		Context: map[string]any{"durationMs": 12, "ok": true},
		Message: "done",
		Thread:  RecordThreadOptions{Label: "minion-focus start", Contract: "focus:2", Role: "runner", Refs: map[string]string{"user": "u1"}, Tags: []string{"cli"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := et.actions(); !reflect.DeepEqual(got, []string{ActionRecordThreadEvent}) {
		t.Fatalf("want one recordThreadEvent, got %v", got)
	}
	q := et.last()
	if q["threadKey"] != "minion-focus:start" || q[FieldStepName] != "start" || q[FieldStatus] != StatusSuccess || q[FieldService] != "minion-focus" {
		t.Fatalf("unexpected event %v", q)
	}
	if _, ok := q[FieldThreadID]; ok {
		t.Fatal("a key-addressed step must not send threadId")
	}
	if !reflect.DeepEqual(q[FieldContext], map[string]string{"durationMs": "12", "ok": "true"}) {
		t.Fatalf("context %v", q[FieldContext])
	}
	if asMap(q[FieldMetadata])["message"] != "done" {
		t.Fatalf("metadata %v", q[FieldMetadata])
	}
	wantThread := map[string]any{"label": "minion-focus start", FieldContractName: "focus:2", FieldRole: "runner", FieldRefs: map[string]string{"user": "u1"}, FieldTags: []string{"cli"}}
	if !reflect.DeepEqual(q["thread"], wantThread) {
		t.Fatalf("thread options %v", q["thread"])
	}
	if asString(q["requestId"]) == "" {
		t.Fatal("record must be correlated by request ID")
	}
	if result.ThreadID != "thread-1" || result.ThreadKey != "minion-focus:start" || result.StepID != "step-1" || result.Status != StatusSuccess {
		t.Fatalf("result %+v", result)
	}
}

func TestRecordUsesTheSameDefaultIdempotencyKeyAsStep(t *testing.T) {
	conn, et := connectEngine(t, func(map[string]any) map[string]any { return map[string]any{FieldThreadID: "t", FieldStepID: "s"} })
	if _, err := conn.Record(context.Background(), "k", "charge", RecordOptions{Context: map[string]any{"orderId": "A1"}, Status: StatusFailed}); err != nil {
		t.Fatal(err)
	}
	step := newThreadStep("charge", newThreadInstance(conn, "t", "", "", "", nil), "svc").AddContext(map[string]any{"orderId": "A1"})
	if got := et.last()[FieldIdempotencyKey]; got != step.generateIdempotencyKey() {
		t.Fatalf("key %v, want %v", got, step.generateIdempotencyKey())
	}
	if et.last()[FieldStatus] != StatusFailed {
		t.Fatal("status not sent")
	}
	if _, ok := et.last()["thread"]; ok {
		t.Fatal("no thread options were given")
	}
	if _, err := conn.Record(context.Background(), "k", "charge", RecordOptions{IdempotencyKey: "run-7"}); err != nil {
		t.Fatal(err)
	}
	if et.last()[FieldIdempotencyKey] != "run-7" {
		t.Fatal("manual idempotency key ignored")
	}
}

func TestRecordReportsDuplicatesLikeStep(t *testing.T) {
	conn, _ := connectEngine(t, func(map[string]any) map[string]any {
		return map[string]any{FieldStatus: "error", FieldMessage: "Step with this signature already recorded", FieldIsDuplicate: true, FieldThreadID: "thread-1"}
	})
	result, err := conn.Record(context.Background(), "k", "charge")
	if !IsDuplicateError(err) || result == nil || !result.Duplicate || result.ThreadID != "thread-1" || result.ThreadKey != "k" {
		t.Fatalf("result %+v err %v", result, err)
	}
}

func TestRecordReturnsValidationWhenWaitForIsSet(t *testing.T) {
	conn, et := connectEngine(t, func(map[string]any) map[string]any {
		return map[string]any{FieldThreadID: "t", FieldStepID: "e1", "validation": map[string]any{"decision": "passed", "stepId": "e1", "threadId": "t", "stepName": "charge"}}
	})
	result, err := conn.Record(context.Background(), "k", "charge", RecordOptions{WaitFor: true, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if et.last()["waitFor"] != true || et.last()["timeoutMs"] != 2000 || result.Validation == nil || result.Validation.Decision != "passed" {
		t.Fatalf("result %+v sent %v", result, et.last())
	}
}

func TestRecordErrorsCarryTheKeyAndOldEnginesGetAClearError(t *testing.T) {
	conn, _ := connectEngine(t, func(q map[string]any) map[string]any {
		msg := "Cannot add steps to completed thread"
		if q["threadKey"] == "old" {
			msg = "Thread ID is required"
		}
		return map[string]any{FieldStatus: "error", FieldMessage: msg}
	})
	_, err := conn.Record(context.Background(), "done", "x")
	var requestErr *RequestError
	if !errors.As(err, &requestErr) || requestErr.IdempotencyKey == "" || requestErr.Message != "Cannot add steps to completed thread" {
		t.Fatalf("err %v", err)
	}
	_, err = conn.Record(context.Background(), "old", "x")
	if !errors.As(err, &requestErr) || requestErr.Code != CodeUnsupportedEngine {
		t.Fatalf("err %v", err)
	}
}

func TestInvalidRecordInputNeverReachesTheEngine(t *testing.T) {
	conn, et := connectEngine(t, func(map[string]any) map[string]any { t.Error("must not send"); return nil })
	ctx := context.Background()
	long := make([]byte, 1025)
	for i := range long {
		long[i] = 'a'
	}
	cases := []func() error{
		func() error { _, err := conn.Record(ctx, "", "s"); return err },
		func() error { _, err := conn.Record(ctx, " ", "s"); return err },
		func() error { _, err := conn.Record(ctx, string(long), "s"); return err },
		func() error { _, err := conn.Record(ctx, "k", " "); return err },
		func() error { _, err := conn.Record(ctx, "k", "s", RecordOptions{Status: "skipped"}); return err },
		func() error { _, err := conn.Record(ctx, "k", "s", RecordOptions{}, RecordOptions{}); return err },
		func() error {
			_, err := conn.Record(ctx, "k", "s", RecordOptions{Thread: RecordThreadOptions{Tags: []string{""}}})
			return err
		},
		func() error {
			_, err := conn.Record(ctx, "k", "s", RecordOptions{Thread: RecordThreadOptions{Refs: map[string]string{" ": "x"}}})
			return err
		},
		func() error { _, err := conn.Record(ctx, "k", "s", RecordOptions{IdempotencyKey: " "}); return err },
		func() error { _, err := conn.Record(ctx, "k", "s", RecordOptions{Timeout: time.Hour}); return err },
		func() error { _, err := conn.Record(nil, "k", "s"); return err }, //nolint:staticcheck // nil context is rejected
	}
	for i, call := range cases {
		if call() == nil {
			t.Fatalf("case %d: want an error", i)
		}
	}
	if got := et.actions(); len(got) != 0 {
		t.Fatalf("sent %v", got)
	}
}

func TestCloseLetsInFlightThreadAndItsStepFinishFirst(t *testing.T) {
	// The original bug: Close arrived between the Thread reply and the step.
	conn, et := connectEngine(t, func(q map[string]any) map[string]any {
		if asString(q[FieldAction]) == "thread" {
			time.Sleep(20 * time.Millisecond) // Close starts while Thread is in flight.
			return map[string]any{FieldThreadID: "t1", "threadKey": q["threadKey"]}
		}
		return map[string]any{}
	})
	reported := make(chan error, 1)
	go func() {
		thread, err := conn.Thread(context.Background(), "minion-focus:start")
		if err == nil {
			_, err = thread.Step("start").Success(context.Background())
		}
		reported <- err
	}()
	for len(et.actions()) == 0 {
		time.Sleep(time.Millisecond)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-reported; err != nil {
		t.Fatalf("step lost: %v", err)
	}
	if got := et.actions(); !reflect.DeepEqual(got, []string{"thread", ActionRecordThreadEvent}) {
		t.Fatalf("sent %v", got)
	}
}

func TestShutdownWaitsNoLongerThanItsContext(t *testing.T) {
	conn, _ := connectEngine(t, func(map[string]any) map[string]any { return nil })
	hung := make(chan error, 1)
	go func() { _, err := conn.Thread(context.Background(), "never-answered"); hung <- err }()
	for conn.inFlight.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	if err := conn.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed < 90*time.Millisecond || elapsed > time.Second {
		t.Fatalf("shutdown took %v", elapsed)
	}
	if conn.IsConnected() {
		t.Fatal("still connected")
	}
	if err := <-hung; err == nil {
		t.Fatal("the unanswered request must fail once the connection closes")
	}
	if err := conn.Shutdown(nil); err == nil { //nolint:staticcheck // nil context is rejected
		t.Fatal("nil context must be rejected")
	}
}
