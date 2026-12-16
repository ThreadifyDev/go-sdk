package threadify

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ThreadifyDev/go-sdk/internal/sdkpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func nextParityRequest(t *testing.T, mt *mockTransport, action string, after int) map[string]any {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		messages := mt.getSent()
		for i := after; i < len(messages); i++ {
			if asString(messages[i][FieldAction]) == action {
				return messages[i]
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("missing %s request", action)
	return nil
}
func parityReply(mt *mockTransport, request map[string]any, fields map[string]any) {
	response := map[string]any{"action": request[FieldAction], "requestId": request["requestId"], "status": "success", "threadId": request[FieldThreadID], "stepName": request[FieldStepName]}
	for k, v := range fields {
		response[k] = v
	}
	mt.enqueueResponse(response)
}
func TestParityEngineURL(t *testing.T) {
	gql, err := engineEndpoints("https://example.com/proxy/engine/customer/")
	if err != nil || gql != "https://example.com/proxy/engine/customer/graphql" {
		t.Fatalf("%s %v", gql, err)
	}
	for _, base := range []string{"relative", "ftp://host", "ws://host", "wss://host", "http://user:pass@host", "https://host?", "https://host#", "http://bad host", "http://host:abc", "http://host:99999", "http://host:0", "http://host:"} {
		if _, err := engineEndpoints(base); err == nil {
			t.Fatalf("accepted %s", base)
		}
	}
	mt := newMockTransport()
	mt.enqueueResponse(map[string]any{"action": "connect", "status": "success"})
	conn, err := Connect(context.Background(), "http://engine/proxy", "test", withMockTransport(mt))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if conn.graphqlURL != "http://engine/proxy/graphql" {
		t.Fatal(conn.graphqlURL)
	}
}
func TestParityReferenceMap(t *testing.T) {
	q, err := referenceQuery(map[string]string{"order_id": "ORD-1001"}, RefQuery{Limit: 2, Status: "active"})
	if err != nil || q.RefKey != "order_id" || q.RefValue != "ORD-1001" || q.Limit != 2 || q.Status != "active" {
		t.Fatalf("%+v %v", q, err)
	}
	for _, refs := range []any{nil, map[string]string{}, map[string]string{"a": "b", "c": "d"}, map[string]string{"a": ""}} {
		if _, err := referenceQuery(refs); err == nil {
			t.Fatalf("accepted %+v", refs)
		}
	}
}
func TestParityPermissionAndValidation(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer conn.Close()
	thread := newThreadInstance(conn, "thread-1", "", "", "", nil)
	grants := make(chan *PermissionGrant, 1)
	errs := make(chan error, 1)
	go func() { g, e := thread.Can(context.Background(), "charge", nil); grants <- g; errs <- e }()
	req := nextParityRequest(t, mt, "can", 0)
	parityReply(mt, map[string]any{"action": "can", "requestId": "wrong"}, map[string]any{"decision": "allowed"})
	mt.enqueueResponse(map[string]any{"action": "can", "status": "success", "decision": "allowed"})
	select {
	case <-grants:
		t.Fatal("accepted uncorrelated permission")
	case <-time.After(10 * time.Millisecond):
	}
	parityReply(mt, req, map[string]any{"decision": "allowed", "invocationId": req["invocationId"]})
	grant := <-grants
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	start := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(3 * time.Second)
	step := thread.Step("charge")
	results := make(chan *StepResult, 1)
	go func() {
		r, e := step.WithOptions(ReportOptions{WaitFor: true}).RunWithResult(context.Background(), func(sc *StepContext) error {
			sc.RecordedTimes(start, end)
			sc.Success("done")
			return nil
		})
		results <- r
		errs <- e
	}()
	req = nextParityRequest(t, mt, "recordThreadEvent", 0)
	if req["invocationId"] != grant.InvocationID || req[FieldIdempotencyKey] != grant.InvocationID || req[FieldFinishedAt] != end.Format(time.RFC3339Nano) || !asBool(req["waitFor"]) {
		t.Fatalf("bad report %+v", req)
	}
	parityReply(mt, req, map[string]any{"stepId": "event-1", "validation": map[string]any{"stepId": "event-1", "decision": "passed"}})
	result := <-results
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	if result.StepID != "event-1" || result.Validation.Decision != "passed" {
		t.Fatalf("%+v", result)
	}
}
func TestParityConcurrentWaits(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer conn.Close()
	thread := newThreadInstance(conn, "thread", "", "", "", nil)
	first := make(chan error, 1)
	second := make(chan error, 1)
	go func() { _, e := thread.Can(context.Background(), "first", nil); first <- e }()
	one := nextParityRequest(t, mt, "can", 0)
	before := len(mt.getSent())
	go func() { _, e := thread.Can(context.Background(), "second", nil); second <- e }()
	two := nextParityRequest(t, mt, "can", before)
	parityReply(mt, two, map[string]any{"decision": "allowed", "invocationId": two["invocationId"]})
	if err := <-second; err != nil {
		t.Fatal(err)
	}
	select {
	case <-first:
		t.Fatal("first completed early")
	default:
	}
	parityReply(mt, one, map[string]any{"decision": "allowed", "invocationId": one["invocationId"]})
	if err := <-first; err != nil {
		t.Fatal(err)
	}
}
func TestParityWaitCancellationAndDisconnect(t *testing.T) {
	for _, mode := range []string{"timeout", "cancel", "disconnect"} {
		t.Run(mode, func(t *testing.T) {
			conn, mt := newTestConnection(t)
			defer conn.Close()
			thread := newThreadInstance(conn, "thread", "", "", "", nil)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			opts := &CanOptions{Timeout: time.Second}
			if mode == "timeout" {
				opts.Timeout = 20 * time.Millisecond
			}
			errs := make(chan error, 1)
			go func() { _, err := thread.Can(ctx, "blocked", opts); errs <- err }()
			req := nextParityRequest(t, mt, "can", 0)
			if mode == "cancel" {
				cancel()
			}
			if mode == "disconnect" {
				_ = mt.Close()
			}
			select {
			case err := <-errs:
				var detail *RequestError
				if !errors.As(err, &detail) {
					t.Fatalf("missing structured error: %v", err)
				}
				if detail.InvocationID != req["invocationId"] {
					t.Fatal("missing invocation")
				}
				if mode != "disconnect" {
					cancelled := nextParityRequest(t, mt, "cancelWait", 0)
					if cancelled["targetRequestId"] != req["requestId"] {
						t.Fatal("wrong cancellation")
					}
				}
			case <-time.After(300 * time.Millisecond):
				t.Fatal("wait did not reject promptly")
			}
			count := 0
			conn.pendingRequests.Range(func(_, _ any) bool { count++; return true })
			if count != 0 {
				t.Fatal("leaked request")
			}
		})
	}
}
func TestParityValidationRejectsWrongOrNonfinal(t *testing.T) {
	for _, decision := range []string{"pending", "violated", "unvalidated", "passed"} {
		response := map[string]any{"decision": decision, "stepId": "event"}
		if decision == "passed" {
			response["stepId"] = "wrong"
		}
		_, err := checkedValidation(response, "event")
		var detail *RequestError
		if !errors.As(err, &detail) || detail.StepID != "event" {
			t.Fatalf("%s: %v", decision, err)
		}
	}
}
func TestParityDisconnectRejectsOrdinaryRequest(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer conn.Close()
	errs := make(chan error, 1)
	go func() { _, err := conn.Thread(context.Background(), "order:123"); errs <- err }()
	nextParityRequest(t, mt, "thread", 0)
	_ = mt.Close()
	select {
	case err := <-errs:
		if err == nil {
			t.Fatal("missing error")
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("pending request did not reject")
	}
}

func TestParityWrongInvocationAndDuplicateValidation(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer conn.Close()
	thread := newThreadInstance(conn, "thread", "", "", "", nil)
	errs := make(chan error, 1)
	go func() { _, err := thread.Can(context.Background(), "charge", nil); errs <- err }()
	req := nextParityRequest(t, mt, "can", 0)
	parityReply(mt, req, map[string]any{"decision": "allowed", "invocationId": "different"})
	var detail *RequestError
	if err := <-errs; !errors.As(err, &detail) || detail.Code != "THREADIFY_INVALID_WAIT_RESPONSE" {
		t.Fatalf("%v", err)
	}
	step := thread.Step("charge")
	go func() {
		_, err := step.WithOptions(ReportOptions{WaitFor: true}).RunWithResult(context.Background(), successfulWork)
		errs <- err
	}()
	req = nextParityRequest(t, mt, "recordThreadEvent", 0)
	parityReply(mt, req, map[string]any{"status": "error", "isDuplicate": true, "message": "duplicate"})
	if err := <-errs; !errors.As(err, &detail) || detail.Code != "THREADIFY_REQUEST_FAILED" || detail.IdempotencyKey != req[FieldIdempotencyKey] {
		t.Fatalf("%v", err)
	}
}

func TestParityGrantCancel(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer conn.Close()
	thread := newThreadInstance(conn, "thread", "", "", "", nil)
	grants := make(chan *PermissionGrant, 1)
	errs := make(chan error, 1)
	go func() { g, e := thread.Can(context.Background(), "charge", nil); grants <- g; errs <- e }()
	req := nextParityRequest(t, mt, "can", 0)
	parityReply(mt, req, map[string]any{"decision": "allowed", "invocationId": req["invocationId"]})
	grant := <-grants
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	before := len(mt.getSent())
	go func() { _, err := grant.Cancel(context.Background()); errs <- err }()
	req = nextParityRequest(t, mt, "can", before)
	if !asBool(req["cancel"]) || req["invocationId"] != grant.InvocationID {
		t.Fatal(req)
	}
	parityReply(mt, req, map[string]any{"decision": "cancelled", "invocationId": grant.InvocationID})
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	if _, ok := thread.invocationGrants.Load("charge"); ok {
		t.Fatal("cancelled grant retained")
	}
}

func TestParityHTTPPolicyErrors(t *testing.T) {
	for _, grpcCode := range []codes.Code{codes.ResourceExhausted, codes.PermissionDenied, codes.Unauthenticated} {
		url, engine := newGRPCTestEngine(t, "")
		engine.setResponder(func(_ context.Context, method string, _ map[string]any) (*sdkpb.OperationResponse, error) {
			if method == "Connect" {
				return nil, status.Error(grpcCode, "policy rejected: "+grpcCode.String())
			}
			return nil, nil
		})
		_, err := Connect(context.Background(), url, "fixture-key")
		if status.Code(errors.Unwrap(err)) != grpcCode {
			t.Fatalf("gRPC %s: got %v", grpcCode, err)
		}
	}
	for statusCode, code := range map[int]string{429: "THREADIFY_ALLOWANCE_EXCEEDED", 503: "THREADIFY_LICENSE_UNAVAILABLE", 401: "THREADIFY_HTTP_ERROR"} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(statusCode) }))
		client := newGraphQLClient(server.URL, "fixture-key", time.Second)
		_, err := client.query(context.Background(), "query { threads { id } }", nil)
		var detail *RequestError
		if !errors.As(err, &detail) || detail.Status != statusCode || detail.Code != code {
			t.Fatalf("GraphQL %d: %v", statusCode, err)
		}
		server.Close()
	}
}

func TestParityCanSendsContext(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer conn.Close()
	thread := newThreadInstance(conn, "thread", "", "", "", nil)
	errs := make(chan error, 1)
	go func() {
		_, err := thread.Can(context.Background(), "issue_refund", &CanOptions{Context: map[string]any{"amount": 250}})
		errs <- err
	}()
	req := nextParityRequest(t, mt, "can", 0)
	ctxField, _ := req[FieldContext].(map[string]any)
	if fmt.Sprint(ctxField["amount"]) != "250" || !asBool(req["await"]) {
		t.Fatalf("bad can request %+v", req)
	}
	parityReply(mt, req, map[string]any{"decision": "allowed", "invocationId": req["invocationId"]})
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
}

func TestParityWaitForLooksBack(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer conn.Close()
	thread := newThreadInstance(conn, "thread", "", "", "", nil)
	results := make(chan *WaitResult, 1)
	errs := make(chan error, 1)
	go func() {
		r, err := thread.WaitFor(context.Background(), "funds_settled", nil)
		results <- r
		errs <- err
	}()
	req := nextParityRequest(t, mt, "waitFor", 0)
	if req[FieldStepName] != "funds_settled" || req[FieldStepID] != nil || req["invocationId"] != nil || !asBool(req["await"]) {
		t.Fatalf("bad waitFor request %+v", req)
	}
	parityReply(mt, req, map[string]any{"decision": "passed", "stepId": "event-9"})
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	if r := <-results; r.StepID != "event-9" {
		t.Fatalf("%+v", r)
	}
	if _, ok := thread.invocationGrants.Load("funds_settled"); ok {
		t.Fatal("waitFor must not create a grant")
	}
}

func TestParityWaitForRejectsIncorrectStep(t *testing.T) {
	for decision, code := range map[string]string{
		"violated":    "THREADIFY_VALIDATION_VIOLATED",
		"failed":      "THREADIFY_STEP_FAILED",
		"unavailable": "THREADIFY_VALIDATION_UNAVAILABLE",
	} {
		_, err := checkedOutcome(map[string]any{"decision": decision, "stepId": "event-3"}, "")
		var detail *RequestError
		if !errors.As(err, &detail) || detail.Code != code || detail.StepID != "event-3" {
			t.Fatalf("%s: %v", decision, err)
		}
	}
	if _, err := checkedOutcome(map[string]any{"decision": "passed", "stepId": "other"}, "event-1"); err == nil {
		t.Fatal("accepted a different event")
	}
	if r, err := checkedOutcome(map[string]any{"decision": "passed", "stepId": "event-1"}, "event-1"); err != nil || r.StepID != "event-1" {
		t.Fatalf("%v %v", r, err)
	}
}
