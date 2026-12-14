package threadify

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ThreadifyDev/go-sdk/internal/sdkpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func grpcParityConnection(t *testing.T) (*Connection, *grpcTestEngine) {
	t.Helper()
	url, engine := newGRPCTestEngine(t, "")
	conn, err := Connect(context.Background(), url, "test-api-key", WithGRPC(), WithServiceName("orders-service"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, engine
}

func TestGRPCLegacyLifecycleInvitesAndJoins(t *testing.T) {
	conn, engine := grpcParityConnection(t)
	ctx := context.Background()
	thread, err := conn.Start(ctx, "Order", WithRulebook("flow"), WithRole("seller"), WithRefs(map[string]any{"order": "123"}), WithTags("legacy"))
	if err != nil {
		t.Fatal(err)
	}
	if thread.RulebookName != "flow" || thread.RulebookVersion != 3 {
		t.Fatalf("stored metadata = %#v", thread)
	}
	start, _ := engine.find("StartThread")
	if start.fields["role"] != "seller" || asMap(start.fields["refs"])["label"] != "Order" {
		t.Fatalf("legacy creation = %#v", start.fields)
	}
	invite, err := thread.InviteParty(ctx, InviteOptions{Role: "reviewer", AccessLevel: ForObserver, ExpiresIn: "1h"})
	if err != nil {
		t.Fatal(err)
	}
	if invite.Token != "signed.invite.token" || invite.ExpiresAt != time.Unix(1800000000, 0).UTC().Format(time.RFC3339) {
		t.Fatalf("invite = %#v", invite)
	}
	joined, err := conn.Join(ctx, WithJoinToken(invite.Token))
	if err != nil || joined.AccessLevel != "observer" {
		t.Fatalf("token join = %#v, %v", joined, err)
	}
	if _, err := conn.Join(ctx, WithJoinThreadID(thread.ThreadID), WithJoinRole("seller")); err != nil {
		t.Fatal(err)
	}
	joins := engine.all("JoinThread")
	if joins[0].fields["threadToken"] != invite.Token || joins[1].fields["threadId"] != thread.ThreadID || joins[1].fields["role"] != "seller" {
		t.Fatalf("join forms = %#v", joins)
	}
	linked := "11111111-2222-3333-4444-555555555555"
	if err := thread.LinkThread(ctx, linked, "parent"); err != nil {
		t.Fatal(err)
	}
	if thread.Refs["linkedThread:parent"] != linked {
		t.Fatal("linked thread ref was lost")
	}
	complete, err := thread.Complete(ctx, "done")
	if err != nil || complete.Status != "completed" {
		t.Fatalf("complete = %#v, %v", complete, err)
	}
	thread, err = conn.Thread(ctx, "another-order")
	if err != nil {
		t.Fatal(err)
	}
	cancelled, err := thread.Cancel(ctx, "abandoned")
	if err != nil || cancelled.Status != "cancelled" {
		t.Fatalf("cancel = %#v, %v", cancelled, err)
	}
	ends := engine.all("CloseThread")
	if ends[0].fields["reason"] != "done" || ends[1].fields["reason"] != "abandoned" {
		t.Fatalf("end reasons = %#v", ends)
	}
	engine.setResponder(func(_ context.Context, method string, fields map[string]any) (*sdkpb.OperationResponse, error) {
		if method == "JoinThread" {
			return grpcTestResponse(map[string]any{"action": "joinThread", "status": "error", "code": "invite_required", "message": "cross-team invite required"}), nil
		}
		return nil, nil
	})
	_, err = conn.Join(ctx, WithJoinThreadID("another-team-thread"))
	var detail *RequestError
	if !errors.As(err, &detail) || detail.Code != "invite_required" {
		t.Fatalf("join policy error = %v", err)
	}
}

func TestGRPCRecordAndStepPayloadParity(t *testing.T) {
	conn, engine := grpcParityConnection(t)
	ctx := context.Background()
	thread, err := conn.Thread(ctx, "order:payload", ThreadOptions{Label: "Payload", Rulebook: "flow", Role: "seller", Refs: map[string]string{"order": "123"}, Tags: []string{"one", "two"}})
	if err != nil {
		t.Fatal(err)
	}
	start, _ := engine.find("StartThread")
	if start.fields["label"] != "Payload" || start.fields["rulebookName"] != "flow" || !reflect.DeepEqual(start.fields["tags"], []any{"one", "two"}) {
		t.Fatalf("thread options = %#v", start.fields)
	}
	started := time.Date(2026, 12, 12, 0, 0, 0, 123, time.UTC)
	finished := started.Add(time.Second)
	payload := map[string]any{"nested": map[string]any{"enabled": true}, "items": []any{float64(1), "two", nil}}
	result, err := thread.Step("rich").WithOptions(ReportOptions{WaitFor: true, Timeout: 2 * time.Second}).RunWithResult(ctx, func(sc *StepContext) error {
		sc.IdempotencyKey("manual-key")
		sc.AddContext(map[string]any{"amount": 42, "flag": true})
		sc.RecordedTimes(started, finished)
		sc.SubStepAt("received", payload, started)
		sc.SubStep("attempt", nil, StatusFailed)
		sc.Success(map[string]any{"message": "done", "details": payload})
		return nil
	})
	if err != nil || result.Validation == nil || result.Validation.Decision != "passed" {
		t.Fatalf("validated report = %#v, %v", result, err)
	}
	call := engine.all("RecordThreadEvent")[0].fields
	if call["startedAt"] != started.Format(time.RFC3339Nano) || call["finishedAt"] != finished.Format(time.RFC3339Nano) || call["idempotencyKey"] != "manual-key" {
		t.Fatalf("timestamps/key = %#v", call)
	}
	if asMap(call["context"])["flag"] != "true" || !reflect.DeepEqual(asMap(call["threadify_metadata"])["details"], payload) {
		t.Fatalf("context/metadata = %#v", call)
	}
	substeps := asSlice(call["subSteps"])
	if len(substeps) != 2 || !reflect.DeepEqual(asMap(substeps[0])["payload"], payload) || asMap(substeps[1])["status"] != "failed" {
		t.Fatalf("substeps = %#v", substeps)
	}
	if _, err := thread.Step("failed").RunWithResult(ctx, func(sc *StepContext) error { sc.Failed("failure details"); return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := thread.Step("error").RunWithResult(ctx, func(sc *StepContext) error { sc.Error(map[string]any{"kind": "network"}); return nil }); err != nil {
		t.Fatal(err)
	}
	recorded, err := conn.Step("order:keyed", "accepted").WithOptions(ReportOptions{
		ServiceName: "api", Thread: &ThreadOptions{Label: "Keyed", Rulebook: "flow", Role: "seller", Refs: map[string]string{"order": "123"}, Tags: []string{"keyed"}},
		WaitFor: true, Timeout: 2 * time.Second,
	}).RunWithResult(ctx, func(sc *StepContext) error {
		sc.AddContext(map[string]any{"total": 99})
		sc.Success(map[string]any{"extra": payload})
		sc.IdempotencyKey("keyed-id")
		return nil
	})
	if err != nil || recorded.ThreadKey != "order:keyed" || recorded.Validation == nil {
		t.Fatalf("keyed record = %#v, %v", recorded, err)
	}
	calls := engine.all("RecordThreadEvent")
	if calls[1].fields["status"] != "failed" || calls[2].fields["status"] != "error" || calls[3].fields["serviceName"] != "api" || asMap(calls[3].fields["thread"])["rulebookName"] != "flow" {
		t.Fatalf("record variants = %#v", calls)
	}
}

func TestGRPCPermissionGrantLifecycleAndWaitOutcomes(t *testing.T) {
	conn, engine := grpcParityConnection(t)
	ctx := context.Background()
	thread, err := conn.Thread(ctx, "order:permissions")
	if err != nil {
		t.Fatal(err)
	}
	contextData := map[string]any{"amount": float64(42), "allowed": true, "tags": []any{"a", nil}}
	grant, err := thread.Can(ctx, "reserve", &CanOptions{Context: contextData, InvocationID: "invocation-cancel"})
	if err != nil {
		t.Fatal(err)
	}
	if result, err := grant.Cancel(ctx); err != nil || result.Decision != "cancelled" {
		t.Fatalf("grant cancel = %#v, %v", result, err)
	}
	grant, err = thread.Can(ctx, "reserve", &CanOptions{Context: contextData, InvocationID: "invocation-report"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := thread.Step("reserve").RunWithResult(ctx, successfulWork); err != nil {
		t.Fatal(err)
	}
	canCalls := engine.all("Can")
	if !reflect.DeepEqual(canCalls[0].fields["context"], contextData) || canCalls[1].fields["cancel"] != true {
		t.Fatalf("permission payloads = %#v", canCalls)
	}
	if engine.all("RecordThreadEvent")[0].fields["invocationId"] != grant.InvocationID {
		t.Fatal("report did not consume permission invocation")
	}
	if _, exists := thread.runtime().invocationGrants.Load("reserve"); exists {
		t.Fatal("reported invocation was not cleared")
	}
	for _, test := range []struct{ decision, code string }{{"passed", ""}, {"violated", "THREADIFY_VALIDATION_VIOLATED"}, {"failed", "THREADIFY_STEP_FAILED"}, {"unvalidated", "THREADIFY_VALIDATION_UNAVAILABLE"}, {"timed_out", CodeWaitTimeout}, {"cancelled", "THREADIFY_WAIT_CANCELLED"}, {"pending", "THREADIFY_SYNC_WAIT_UNSUPPORTED"}} {
		t.Run(test.decision, func(t *testing.T) {
			engine.setResponder(func(_ context.Context, method string, fields map[string]any) (*sdkpb.OperationResponse, error) {
				if method == "WaitFor" {
					return grpcTestResponse(map[string]any{"action": "waitFor", "status": "success", "decision": test.decision, "stepId": "exact-event", "violations": []any{map[string]any{"rule": "limit"}}}), nil
				}
				return nil, nil
			})
			result, err := thread.WaitFor(ctx, "settled", &WaitForOptions{StepID: "exact-event"})
			if test.code == "" {
				if err != nil || result.StepID != "exact-event" {
					t.Fatalf("result = %#v, %v", result, err)
				}
				return
			}
			var detail *RequestError
			if !errors.As(err, &detail) || detail.Code != test.code {
				t.Fatalf("expected %s, got %v", test.code, err)
			}
		})
	}
}

func TestGRPCDomainErrorsDuplicatesAndTransportErrors(t *testing.T) {
	conn, engine := grpcParityConnection(t)
	thread, err := conn.Thread(context.Background(), "order:errors")
	if err != nil {
		t.Fatal(err)
	}
	engine.setResponder(func(_ context.Context, method string, fields map[string]any) (*sdkpb.OperationResponse, error) {
		switch method {
		case "RecordThreadEvent":
			return grpcTestResponse(map[string]any{"action": "recordThreadEvent", "status": "error", "isDuplicate": true, "message": "already recorded", "stepId": "original-step", "threadId": "thread-123", "threadKey": fields["threadKey"]}), nil
		case "Can":
			return grpcTestResponse(map[string]any{"action": "can", "status": "success", "decision": "denied", "invocationId": fields["invocationId"], "message": "limit exceeded"}), nil
		case "StartThread":
			return nil, status.Error(codes.ResourceExhausted, "quota exhausted")
		}
		return nil, nil
	})
	duplicate, err := thread.Step("dup").RunWithResult(context.Background(), successfulWork)
	if !IsDuplicateError(err) || duplicate == nil || !duplicate.Duplicate {
		t.Fatalf("duplicate = %#v, %v", duplicate, err)
	}
	duplicate, err = conn.Step("order:duplicate", "dup").RunWithResult(context.Background(), successfulWork)
	if !IsDuplicateError(err) || duplicate == nil || !duplicate.Duplicate {
		t.Fatalf("record duplicate = %#v, %v", duplicate, err)
	}
	_, err = thread.Can(context.Background(), "denied", nil)
	var detail *RequestError
	if !errors.As(err, &detail) || detail.Code != "THREADIFY_PERMISSION_DENIED" {
		t.Fatalf("permission denial = %v", err)
	}
	_, err = conn.Thread(context.Background(), "quota")
	if !errors.As(err, &detail) || detail.Response["code"] != "grpc_resourceexhausted" || !strings.Contains(err.Error(), "quota exhausted") {
		t.Fatalf("transport quota = %v", err)
	}
}

func TestGRPCNotificationWaitFailsPromptlyWhenStreamDisconnects(t *testing.T) {
	conn, engine := grpcParityConnection(t)
	thread, err := conn.Thread(context.Background(), "order:notification-wait")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := thread.WaitForNotification(ctx, "later", &WaitOptions{Timeout: 30 * time.Second})
		done <- err
	}()
	deadline := time.Now().Add(time.Second)
	for {
		if _, ok := thread.runtime().pendingWaits.Load("later"); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("notification wait never registered")
		}
		time.Sleep(time.Millisecond)
	}
	engine.closeOnce.Do(func() { close(engine.closed) })
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "closed") {
			t.Fatalf("notification wait error = %v", err)
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("notification wait stayed pending after disconnect")
	}
}
