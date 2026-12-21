package threadify

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func successfulWork(*StepContext) error { return nil }

func acceptedStep(q map[string]any) map[string]any {
	return map[string]any{FieldThreadID: "id", FieldStepID: "step1", "threadKey": q["threadKey"]}
}

func TestOnlyScopedStepEntryPoints(t *testing.T) {
	if _, ok := reflect.TypeOf((*Connection)(nil)).MethodByName("Record"); ok {
		t.Fatal("Connection.Record must not remain available")
	}
	for _, name := range []string{"Success", "Failed", "Error", "AddContext", "IdempotencyKey", "SubStep"} {
		if _, ok := reflect.TypeOf((*Step)(nil)).MethodByName(name); ok {
			t.Fatalf("manual step method %s must not remain available", name)
		}
	}
}

func TestScopedStepReturnsTypedValueAndReportsOnce(t *testing.T) {
	conn, et := connectEngine(t, acceptedStep)
	thread := newThreadInstance(conn, "id", "", "", "", nil)
	type ticket struct{ Secret string }
	original := &ticket{"local only"}
	start := time.Now()
	result, err := RunStep(context.Background(), thread, "charge", func(sc *StepContext) (*ticket, error) {
		sc.AddContext(map[string]any{"id": "ORD-123"})
		sc.AddContext(map[string]any{"amount": 99.99})
		sc.IdempotencyKey("manual-1")
		sc.Success(map[string]any{"message": "paid", "details": "included"})
		sc.SubStep("validate", map[string]any{"items": 5})
		sc.SubStep("decline", nil, StatusFailed)
		time.Sleep(2 * time.Millisecond)
		if len(et.actions()) > 0 {
			t.Fatal("sent before callback finished")
		}
		return original, nil
	})
	if err != nil || result != original {
		t.Fatalf("value=%v error=%v", result, err)
	}
	if got := et.actions(); !reflect.DeepEqual(got, []string{ActionRecordThreadEvent}) {
		t.Fatal(got)
	}
	event := et.last()
	if event[FieldThreadID] != "id" || event[FieldIdempotencyKey] != "manual-1" || event[FieldStatus] != StatusSuccess || event[FieldStepName] != "charge" {
		t.Fatal(event)
	}
	if !reflect.DeepEqual(event[FieldContext], map[string]string{"id": "ORD-123", "amount": "99.99"}) {
		t.Fatal(event)
	}
	if asMap(event[FieldMetadata])["details"] != "included" || strings.Contains(fmt.Sprint(event), original.Secret) {
		t.Fatal(event)
	}
	if _, ok := event["refs"]; ok {
		t.Fatal("step should not carry refs")
	}
	started, err := time.Parse(time.RFC3339Nano, asString(event[FieldStartedAt]))
	if err != nil || started.Before(start) {
		t.Fatal(event)
	}
	finished, err := time.Parse(time.RFC3339Nano, asString(event[FieldFinishedAt]))
	if err != nil || finished.Sub(started) < time.Millisecond {
		t.Fatal(event)
	}
	children := event[FieldSubSteps].([]map[string]any)
	if len(children) != 2 || children[0][FieldStatus] != StatusSuccess || children[1][FieldStatus] != StatusFailed {
		t.Fatal(children)
	}
}

func TestScopedStepOutcomes(t *testing.T) {
	workErr := errors.New("sensitive operation error")
	for _, tt := range []struct {
		name, status, message string
		work                  func(*StepContext) error
		wantErr               error
	}{
		{"default", StatusSuccess, "", successfulWork, nil},
		{"unlabelled", StatusFailed, "", func(sc *StepContext) error { sc.Failed(); return nil }, nil},
		{"custom", StatusSuccess, "Done", func(sc *StepContext) error { sc.Success("Done"); return nil }, nil},
		{"business", StatusFailed, "Declined", func(sc *StepContext) error { sc.Failed("Declined"); return nil }, nil},
		{"manual error", StatusError, "Offline", func(sc *StepContext) error { sc.Error("Offline"); return nil }, nil},
		{"automatic", StatusError, "Operation errored", func(*StepContext) error { return workErr }, workErr},
		{"after success", StatusError, "Operation errored", func(sc *StepContext) error { sc.Success("Done"); return workErr }, workErr},
		{"custom error", StatusError, "Unavailable", func(sc *StepContext) error { sc.Failed("Unavailable"); return workErr }, workErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			conn, et := connectEngine(t, acceptedStep)
			result, err := conn.StepByID("id", "charge").RunWithResult(context.Background(), tt.work)
			if err != tt.wantErr || result == nil || result.Status != tt.status || result.ThreadID != "id" || result.StepName != "charge" || result.Duplicate || result.StepID != "step1" {
				t.Fatalf("result=%+v, err=%v", result, err)
			}
			event := et.last()
			if len(et.actions()) != 1 || event[FieldThreadID] != "id" || event["threadKey"] != nil || event[FieldStatus] != tt.status {
				t.Fatal(event)
			}
			if asString(asMap(event[FieldMetadata])[FieldMessage]) != tt.message || strings.Contains(fmt.Sprint(event), workErr.Error()) {
				t.Fatal(event)
			}
		})
	}
}

func TestScopedStepSubsteps(t *testing.T) {
	conn, et := connectEngine(t, acceptedStep)
	workErr := errors.New("sensitive")
	err := conn.Step("order:1", "pay").Run(context.Background(), func(sc *StepContext) error {
		if err := sc.Step("check", func(child *StepContext) error {
			child.AddContext(map[string]any{"risk": 2})
			child.Success("OK")
			if child.Step("too deep", successfulWork) == nil {
				t.Fatal("unexpected deep nesting")
			}
			return nil
		}); err != nil {
			return err
		}
		if err := sc.Step("decline", func(child *StepContext) error { child.Failed("Declined"); return nil }); err != nil {
			return err
		}
		if err := sc.Step("retry", func(child *StepContext) error { return workErr }); err != workErr {
			t.Fatalf("lost child error: %v", err)
		}
		if len(et.actions()) != 0 {
			t.Fatal("child sent its own request")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	event := et.last()
	children := event[FieldSubSteps].([]map[string]any)
	if len(et.actions()) != 1 || event[FieldStatus] != StatusSuccess || len(children) != 3 || len(event[FieldContext].(map[string]string)) != 0 {
		t.Fatal(event)
	}
	for i, want := range []struct{ status, message string }{{"success", "OK"}, {"failed", "Declined"}, {"failed", "Operation errored"}} {
		child := children[i]
		payload := asMap(child[FieldPayload])
		if child[FieldStatus] != want.status || payload[FieldMessage] != want.message || payload["duration"] == nil || asString(child[FieldRecordedAt]) == "" {
			t.Fatal(child)
		}
	}
	if !reflect.DeepEqual(asMap(children[0][FieldPayload])[FieldContext], map[string]string{"risk": "2"}) {
		t.Fatal(children)
	}
}

func TestScopedStepPanicPreserved(t *testing.T) {
	panicValue := errors.New("private panic")
	conn, et := connectEngine(t, func(map[string]any) map[string]any {
		return map[string]any{FieldStatus: StatusError, FieldMessage: "report rejected"}
	})
	defer func() {
		if got := recover(); got != panicValue {
			t.Fatalf("unexpected panic %v", got)
		}
		event := et.last()
		if len(et.actions()) != 1 || event[FieldStatus] != StatusError || strings.Contains(fmt.Sprint(event), panicValue.Error()) {
			t.Fatal(event)
		}
		child := event[FieldSubSteps].([]map[string]any)[0]
		if child[FieldStatus] != StatusFailed {
			t.Fatal(child)
		}
	}()
	_ = conn.Step("order", "pay").Run(context.Background(), func(sc *StepContext) error {
		return sc.Step("nested", func(*StepContext) error { panic(panicValue) })
	})
}

func TestScopedStepReportFailureDoesNotRepeatWork(t *testing.T) {
	conn, et := connectEngine(t, func(map[string]any) map[string]any {
		return map[string]any{FieldStatus: StatusError, FieldMessage: "denied"}
	})
	step := conn.Step("order", "pay")
	var failed *StepReportError
	called := 0
	v, err := RunStepAs(context.Background(), step, func(sc *StepContext) (int, error) { called++; return 42, nil })
	if !errors.As(err, &failed) || v != 42 || called != 1 || len(et.actions()) != 1 || et.last()[FieldStatus] != StatusSuccess {
		t.Fatalf("v=%v err=%v event=%v", v, err, et.last())
	}
	workErr := errors.New("operation failed")
	err = step.Run(context.Background(), func(*StepContext) error { return workErr })
	if !errors.Is(err, workErr) || !errors.As(err, &failed) || len(et.actions()) != 2 || et.last()[FieldStatus] != StatusError {
		t.Fatalf("lost error: %v", err)
	}
}

func TestScopedStepInvalidContextDoesNotSend(t *testing.T) {
	conn, et := connectEngine(t, acceptedStep)
	for _, set := range []func(sc *StepContext){
		func(sc *StepContext) { sc.SubStep("bad", nil, "invalid_status") },
		func(sc *StepContext) { sc.SubStep("", nil) },
		func(sc *StepContext) { sc.IdempotencyKey("") },
		func(sc *StepContext) { sc.Success(12) },
		func(sc *StepContext) { sc.Failed("a", "b") },
	} {
		if err := conn.Step("order", "pay").Run(context.Background(), func(sc *StepContext) error { set(sc); return nil }); err == nil {
			t.Fatal("invalid step accepted")
		}
	}
	if len(et.actions()) > 0 {
		t.Fatal(et.actions())
	}
}

func TestScopedStepIdempotencyAndIsolation(t *testing.T) {
	conn, et := connectEngine(t, acceptedStep)
	step := conn.Step("order", "charge")
	getKey := func(id string) string {
		result, err := step.RunWithResult(context.Background(), func(sc *StepContext) error {
			sc.AddContext(map[string]any{"orderId": id})
			return nil
		})
		if err != nil || result.IdempotencyKey != et.last()[FieldIdempotencyKey] {
			t.Fatal(err)
		}
		return result.IdempotencyKey
	}
	first := getKey("ORD-123")
	if len(first) != 8 || getKey("ORD-123") != first || getKey("ORD-456") == first {
		t.Fatal("unstable key")
	}
	if err := step.Run(context.Background(), successfulWork); err != nil {
		t.Fatal(err)
	}
	if len(et.last()[FieldContext].(map[string]string)) != 0 {
		t.Fatal("context leaked across executions")
	}
}

func TestScopedStepCancelledDuringWork(t *testing.T) {
	conn, et := connectEngine(t, acceptedStep)
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := conn.Step("order", "pay").Run(parent, func(sc *StepContext) error {
		cancel()
		return sc.Err()
	})
	if err != context.Canceled || len(et.actions()) != 1 || et.last()[FieldStatus] != StatusError {
		t.Fatal(err, et.actions())
	}
}

func TestScopedStepConcurrentChildren(t *testing.T) {
	conn, et := connectEngine(t, acceptedStep)
	err := conn.Step("order", "concurrent").Run(context.Background(), func(sc *StepContext) error {
		var group sync.WaitGroup
		for i := 0; i < 10; i++ {
			group.Go(func() {
				name := fmt.Sprintf("child-%d", i)
				sc.AddContext(map[string]any{name: i})
				if err := sc.Step(name, successfulWork); err != nil {
					t.Error(err)
				}
			})
		}
		group.Wait()
		return nil
	})
	if err != nil || len(et.actions()) != 1 || len(et.last()[FieldSubSteps].([]map[string]any)) != 10 {
		t.Fatal(err, et.last())
	}
}

func TestThreadInstance_InviteParty(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	mt.enqueueResponse(map[string]any{
		"action":   "startThread",
		"status":   "success",
		"threadId": "thread-invite-001",
	})

	ctx := context.Background()
	thread, _ := conn.Start(ctx, "")

	//nolint:gosec // false positive in test
	mt.enqueueResponse(map[string]any{
		"action":      "inviteParty",
		"status":      "success",
		"threadToken": "jwt-token-here",
		"role":        "supplier",
		"accessLevel": "external",
		"expiresAt":   "2026-03-01T00:00:00Z",
	})

	resp, err := thread.InviteParty(ctx, InviteOptions{Role: "supplier"})
	if err != nil {
		t.Fatalf("InviteParty() error: %v", err)
	}

	if resp.Token != "jwt-token-here" {
		t.Errorf("expected token 'jwt-token-here', got %q", resp.Token)
	}
	if resp.Role != "supplier" {
		t.Errorf("expected role 'supplier', got %q", resp.Role)
	}
}

func TestThreadInstance_InviteParty_MissingRole(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	mt.enqueueResponse(map[string]any{
		"action":   "startThread",
		"status":   "success",
		"threadId": "thread-invite-002",
	})

	ctx := context.Background()
	thread, _ := conn.Start(ctx, "")

	_, err := thread.InviteParty(ctx, InviteOptions{})
	if err == nil {
		t.Error("expected error for missing role")
	}
}

func TestThreadInstance_AddRefs(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	mt.enqueueResponse(map[string]any{
		"action":   "startThread",
		"status":   "success",
		"threadId": "thread-refs-001",
	})

	ctx := context.Background()
	thread, _ := conn.Start(ctx, "")

	mt.enqueueResponse(map[string]any{
		"action": "addRefs",
		"status": "success",
	})

	err := thread.AddRefs(ctx, map[string]string{
		"orderId":    "ORD-123",
		"customerId": "CUST-456",
	})
	if err != nil {
		t.Fatalf("AddRefs() error: %v", err)
	}

	if thread.Refs["orderId"] != "ORD-123" {
		t.Errorf("expected ref orderId 'ORD-123', got %q", thread.Refs["orderId"])
	}
}

func TestThreadInstance_AddRefs_Empty(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	mt.enqueueResponse(map[string]any{
		"action":   "startThread",
		"status":   "success",
		"threadId": "thread-refs-002",
	})

	ctx := context.Background()
	thread, _ := conn.Start(ctx, "")

	err := thread.AddRefs(ctx, map[string]string{})
	if err == nil {
		t.Error("expected error for empty refs")
	}
}

func TestThreadInstance_LinkThread(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	mt.enqueueResponse(map[string]any{
		"action":   "startThread",
		"status":   "success",
		"threadId": "thread-link-001",
	})

	ctx := context.Background()
	thread, _ := conn.Start(ctx, "")

	mt.enqueueResponse(map[string]any{
		"action": "addRefs",
		"status": "success",
	})

	validUUID := "a1b2c3d4-e5f6-7890-abcd-ef1234567890"
	err := thread.LinkThread(ctx, validUUID, "parent")
	if err != nil {
		t.Fatalf("LinkThread() error: %v", err)
	}

	if thread.Refs["linkedThread:parent"] != validUUID {
		t.Errorf("expected linked thread ref, got %v", thread.Refs)
	}
}

func TestThreadInstance_LinkThread_InvalidUUID(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	mt.enqueueResponse(map[string]any{
		"action":   "startThread",
		"status":   "success",
		"threadId": "thread-link-002",
	})

	ctx := context.Background()
	thread, _ := conn.Start(ctx, "")

	err := thread.LinkThread(ctx, "not-a-uuid", "parent")
	if err == nil {
		t.Error("expected error for invalid UUID format")
	}
}

func TestThreadInstance_Cancel(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	mt.enqueueResponse(map[string]any{
		"action":   "startThread",
		"status":   "success",
		"threadId": "thread-end-001",
	})

	ctx := context.Background()
	thread, _ := conn.Start(ctx, "")

	mt.enqueueResponse(map[string]any{
		"action":       "threadEnd",
		"status":       "success",
		"threadStatus": "cancelled",
		"cancelledAt":  "2026-02-18T12:00:00Z",
		"message":      "Thread cancelled",
	})

	resp, err := thread.Cancel(ctx, "User requested cancellation")
	if err != nil {
		t.Fatalf("Cancel() error: %v", err)
	}

	if resp.Status != "cancelled" {
		t.Errorf("expected status 'cancelled', got %q", resp.Status)
	}
	if resp.EndedAt != "2026-02-18T12:00:00Z" {
		t.Errorf("expected endedAt, got %q", resp.EndedAt)
	}
}

func TestThreadInstance_Complete(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	mt.enqueueResponse(map[string]any{
		"action":   "startThread",
		"status":   "success",
		"threadId": "thread-complete-001",
	})

	ctx := context.Background()
	thread, _ := conn.Start(ctx, "")

	mt.enqueueResponse(map[string]any{
		"action":       "threadEnd",
		"status":       "success",
		"threadStatus": "completed",
		"completedAt":  "2026-02-18T12:00:00Z",
		"message":      "Thread completed",
	})

	resp, err := thread.Complete(ctx, "All steps done")
	if err != nil {
		t.Fatalf("Complete() error: %v", err)
	}

	if resp.Status != "completed" {
		t.Errorf("expected status 'completed', got %q", resp.Status)
	}
}

func TestThreadInstance_WaitFor_Timeout(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	mt.enqueueResponse(map[string]any{
		"action":   "startThread",
		"status":   "success",
		"threadId": "thread-wait-001",
	})

	ctx := context.Background()
	thread, _ := conn.Start(ctx, "")

	_, err := thread.WaitForNotification(ctx, "some_step", &WaitOptions{
		Timeout: 100 * time.Millisecond,
	})
	if err == nil {
		t.Error("expected timeout error")
	}
}

func TestThreadInstance_WaitFor_EmptyStepName(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	mt.enqueueResponse(map[string]any{
		"action":   "startThread",
		"status":   "success",
		"threadId": "thread-wait-002",
	})

	ctx := context.Background()
	thread, _ := conn.Start(ctx, "")

	_, err := thread.WaitForNotification(ctx, "", nil)
	if err == nil {
		t.Error("expected error for empty step name")
	}
}

func TestScopedStepReservesGrantBeforeCallback(t *testing.T) {
	conn, et := connectEngine(t, func(q map[string]any) map[string]any {
		if q[FieldAction] == ActionCan {
			return map[string]any{"decision": "allowed", "invocationId": q["invocationId"]}
		}
		return acceptedStep(q)
	})
	ctx := context.Background()
	thread, err := conn.Thread(ctx, "order")
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []*Step{thread.Step("pay"), conn.Step("order", "pay"), conn.StepByID("id", "pay")} {
		grant, err := thread.Can(ctx, "pay", nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := step.Run(ctx, nil); err == nil {
			t.Fatal("expected preflight failure")
		}
		err = step.Run(ctx, func(*StepContext) error {
			if err := thread.Step("pay").Run(ctx, successfulWork); err != nil {
				return err
			}
			if et.last()["invocationId"] != nil {
				t.Fatal("later callback consumed the grant")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if et.last()["invocationId"] != grant.InvocationID || et.last()[FieldIdempotencyKey] != grant.InvocationID {
			t.Fatal(et.last())
		}
	}
}

func TestAddContextPrivateMarksPrivateKeysInMetadata(t *testing.T) {
	conn, et := connectEngine(t, acceptedStep)
	thread := newThreadInstance(conn, "id", "", "", "", nil)
	err := thread.Step("charge").Run(context.Background(), func(sc *StepContext) error {
		sc.AddContext(map[string]any{"ssn": "123-45-6789", "temp": "x"}, true)
		sc.AddContext(map[string]any{"temp": "public", "amount": 10})
		sc.Success("paid")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	meta := asMap(et.last()[FieldMetadata])
	if meta["message"] != "paid" || !reflect.DeepEqual(meta["privateKeys"], []string{"ssn"}) {
		t.Fatalf("unexpected metadata: %#v", meta)
	}
}
