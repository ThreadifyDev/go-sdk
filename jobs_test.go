package threadify

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ThreadifyDev/go-sdk/internal/sdkpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/structpb"
)

var jobGRPCMethodActions = map[string]string{
	"Connect":         ActionConnect,
	"CloseConnection": "closeConnection",
	"Heartbeat":       ActionHeartbeat,
	"RegisterJobs":    ActionRegisterJobs,
	"JobHeartbeat":    ActionJobHeartbeat,
	"JobStepLoad":     ActionJobStepLoad,
	"JobStepSave":     ActionJobStepSave,
	"JobComplete":     ActionJobComplete,
	"JobFail":         ActionJobFail,
	"JobRelease":      ActionJobRelease,
}

func jsonToOperationResponse(fields map[string]any) *sdkpb.OperationResponse {
	raw, err := json.Marshal(fields)
	if err != nil {
		panic(err)
	}
	var normalized map[string]any
	if err := json.Unmarshal(raw, &normalized); err != nil {
		panic(err)
	}
	data, err := structpb.NewStruct(normalized)
	if err != nil {
		panic(err)
	}
	return &sdkpb.OperationResponse{
		Status:  asString(normalized[FieldStatus]),
		Code:    asString(normalized[FieldCode]),
		Message: asString(normalized[FieldMessage]),
		Data:    data,
	}
}

type mockAppJobEngine struct {
	url       string
	mu        sync.Mutex
	seen      []map[string]any
	pushCh    chan *sdkpb.OperationResponse
	closed    chan struct{}
	closeOnce sync.Once
}

func startMockAppJobEngine(t *testing.T, handler func(send func(map[string]any), msg map[string]any)) *mockAppJobEngine {
	t.Helper()
	eng := &mockAppJobEngine{
		pushCh: make(chan *sdkpb.OperationResponse, 16),
		closed: make(chan struct{}),
	}
	const sessionID = "job-test-session"
	authenticate := func(ctx context.Context) error {
		md, _ := metadata.FromIncomingContext(ctx)
		if values := md.Get("x-threadify-session"); len(values) != 1 || values[0] != sessionID {
			return status.Error(codes.Unauthenticated, "unknown session")
		}
		return nil
	}

	service := (&sdkpb.OperationResponse{}).ProtoReflect().Descriptor().ParentFile().Services().ByName("ThreadifyService")
	desc := grpc.ServiceDesc{
		ServiceName: grpcService,
		HandlerType: (*interface{})(nil),
	}
	for i := 0; i < service.Methods().Len(); i++ {
		method := service.Methods().Get(i)
		methodName := string(method.Name())
		if methodName == "Watch" {
			continue
		}
		desc.Methods = append(desc.Methods, grpc.MethodDesc{
			MethodName: methodName,
			Handler: func(_ any, ctx context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				req := dynamicpb.NewMessage(method.Input())
				if err := decode(req); err != nil {
					return nil, err
				}
				raw, err := protojson.Marshal(req)
				if err != nil {
					return nil, err
				}
				msg := map[string]any{}
				if err := json.Unmarshal(raw, &msg); err != nil {
					return nil, err
				}
				action := jobGRPCMethodActions[methodName]
				if action == "" {
					action = methodName
				}
				msg[FieldAction] = action

				eng.mu.Lock()
				eng.seen = append(eng.seen, msg)
				eng.mu.Unlock()

				if action == ActionConnect {
					resp := jsonToOperationResponse(map[string]any{
						FieldAction: ActionConnect,
						FieldStatus: StatusSuccess,
						"ownerId":   "u-1",
						"companyId": "co-1",
					})
					resp.SessionId = sessionID
					return resp, nil
				}
				if err := authenticate(ctx); err != nil {
					return nil, err
				}
				if action == "closeConnection" {
					eng.closeOnce.Do(func() { close(eng.closed) })
					return jsonToOperationResponse(map[string]any{
						FieldAction: "closeConnection",
						FieldStatus: StatusSuccess,
					}), nil
				}
				if action == ActionJobStepLoad && asInt(msg["seq"]) == 0 {
					return jsonToOperationResponse(map[string]any{
						FieldAction: action,
						FieldStatus: StatusSuccess,
						"requestId": msg["requestId"],
						"hit":       false,
					}), nil
				}
				var reply *sdkpb.OperationResponse
				send := func(m map[string]any) {
					reply = jsonToOperationResponse(m)
				}
				if handler != nil {
					handler(send, msg)
				}
				if reply == nil {
					reply = jsonToOperationResponse(map[string]any{
						FieldAction: action,
						FieldStatus: StatusSuccess,
						"requestId": msg["requestId"],
					})
				}
				return reply, nil
			},
		})
	}
	desc.Streams = []grpc.StreamDesc{{
		StreamName:    "Watch",
		ServerStreams: true,
		Handler: func(_ any, stream grpc.ServerStream) error {
			if err := stream.RecvMsg(&sdkpb.EmptyRequest{}); err != nil {
				return err
			}
			if err := authenticate(stream.Context()); err != nil {
				return err
			}
			if err := stream.SendMsg(jsonToOperationResponse(map[string]any{
				FieldAction: "ready",
				FieldStatus: StatusSuccess,
			})); err != nil {
				return err
			}
			for {
				select {
				case frame := <-eng.pushCh:
					if err := stream.SendMsg(frame); err != nil {
						return err
					}
				case <-stream.Context().Done():
					return stream.Context().Err()
				case <-eng.closed:
					return nil
				}
			}
		},
	}}

	server := grpc.NewServer()
	server.RegisterService(&desc, eng)
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	eng.url = "http://" + listener.Addr().String()
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		eng.closeOnce.Do(func() { close(eng.closed) })
		server.Stop()
		_ = listener.Close()
	})
	return eng
}

func (e *mockAppJobEngine) push(msg map[string]any) {
	frame := jsonToOperationResponse(msg)
	select {
	case e.pushCh <- frame:
	case <-e.closed:
	}
}

func (e *mockAppJobEngine) messages() []map[string]any {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]map[string]any, len(e.seen))
	copy(out, e.seen)
	return out
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestAppJobLifecycleCheckpointReplayAndOutput(t *testing.T) {
	var completedMu sync.Mutex
	var completedMsg map[string]any
	var saveMsg, rootMsg map[string]any

	eng := startMockAppJobEngine(t, func(send func(map[string]any), msg map[string]any) {
		reqID := asString(msg["requestId"])
		switch asString(msg[FieldAction]) {
		case ActionRegisterJobs:
			rawJobs := asSlice(msg["jobs"])
			names := make([]string, 0, len(rawJobs))
			for _, j := range rawJobs {
				names = append(names, asString(asMap(j)["name"]))
			}
			send(map[string]any{
				FieldAction: ActionRegisterJobs,
				FieldStatus: StatusSuccess,
				"requestId": reqID,
				"jobs":      names,
			})
		case ActionJobStepLoad:
			seq := asInt(msg["seq"])
			hit := seq == 1
			resp := map[string]any{
				FieldAction: ActionJobStepLoad,
				FieldStatus: StatusSuccess,
				"requestId": reqID,
				"runId":     msg["runId"],
				"hit":       hit,
			}
			if hit {
				resp["result"] = map[string]any{"id": "res-replayed", "ok": true}
			}
			send(resp)
		case ActionJobStepSave:
			completedMu.Lock()
			if asInt(msg["seq"]) == 0 {
				rootMsg = msg
			} else {
				saveMsg = msg
			}
			completedMu.Unlock()
			send(map[string]any{
				FieldAction: ActionJobStepSave,
				FieldStatus: StatusSuccess,
				"requestId": reqID,
				"runId":     msg["runId"],
			})
		case ActionJobComplete:
			completedMu.Lock()
			completedMsg = msg
			completedMu.Unlock()
			send(map[string]any{
				FieldAction: ActionJobComplete,
				FieldStatus: StatusSuccess,
				"requestId": reqID,
				"runId":     msg["runId"],
			})
		}
	})

	var step1Ran atomic.Bool
	var step2Ran atomic.Bool

	type reservationResult struct {
		ID string `json:"id"`
		OK bool   `json:"ok"`
	}

	fulfill := StepDefinition{
		TriggerOnly: true,
		Name:        "fulfill_paid_order",
		Description: "Reserve stock and dispatch",
		Version:     "3",
		Timeout:     5 * time.Minute,
		InputSchema: map[string]any{
			"type":     "object",
			"required": []string{"orderId"},
		},
		Retries: &StepRetryOptions{Attempts: 4, Backoff: 10 * time.Second},
		Run: func(ctx *TriggeredStepContext) (any, error) {
			if ctx.Run.ID != "run-1" || ctx.Run.Attempt != 2 || ctx.Run.Version != "3" {
				t.Errorf("unexpected run meta: %+v", ctx.Run)
			}
			if !ctx.Thread.Has("payment_received") || !ctx.Thread.Succeeded("payment_received") {
				t.Errorf("expected payment_received step to have succeeded")
			}
			if ctx.Thread.ParentID != "parent-1" {
				t.Errorf("expected parentId parent-1, got %q", ctx.Thread.ParentID)
			}

			res, err := StepAs(ctx, "inventory_reserved", func(_ context.Context) (reservationResult, error) {
				step1Ran.Store(true)
				return reservationResult{ID: "res-fresh", OK: true}, nil
			}, CheckpointOptions{
				Refs: func(r any) (map[string]string, error) {
					return map[string]string{"reservation_id": asString(asMap(r)["id"])}, nil
				},
			})
			if err != nil {
				return nil, err
			}
			if res.ID != "res-replayed" {
				t.Errorf("expected replayed reservation id, got %q", res.ID)
			}

			shipment, err := ctx.Step("shipment_dispatched", func(_ context.Context) (any, error) {
				step2Ran.Store(true)
				return map[string]any{"trackingNumber": "TRK-42", "reservationId": res.ID}, nil
			}, CheckpointOptions{
				Refs: func(r any) (map[string]string, error) {
					return map[string]string{"tracking_no": asString(asMap(r)["trackingNumber"])}, nil
				},
				PrivateKeys: []string{"reservationId"},
			})
			if err != nil {
				return nil, err
			}
			return map[string]any{"trackingNumber": asMap(shipment)["trackingNumber"]}, nil
		},
	}

	conn, err := Connect(context.Background(), eng.url, "test-key",
		WithServiceName("order-service"),
		WithSteps(fulfill),
		WithStepConcurrency(5),
	)
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer conn.Close()

	// Verify register_jobs spec
	var regMsg map[string]any
	for _, m := range eng.messages() {
		if asString(m[FieldAction]) == ActionRegisterJobs {
			regMsg = m
			break
		}
	}
	if regMsg == nil {
		t.Fatalf("expected register_jobs message")
	}
	if asInt(regMsg["concurrency"]) != 5 {
		t.Fatalf("expected concurrency 5, got %v", regMsg["concurrency"])
	}
	jobSpec := asMap(asSlice(regMsg["jobs"])[0])
	if asInt(jobSpec["timeoutMs"]) != 300000 || asInt(jobSpec["retryAttempts"]) != 4 || asInt(jobSpec["retryBackoffMs"]) != 10000 {
		t.Fatalf("unexpected job spec: %+v", jobSpec)
	}

	eng.push(map[string]any{
		FieldAction:           ActionJobRun,
		"runId":               "run-1",
		"leaseToken":          "tok-1",
		"job":                 "fulfill_paid_order",
		"version":             "3",
		"attempt":             2,
		"input":               map[string]any{"orderId": "ORD-1"},
		"trigger":             map[string]any{"rulebook": "orders", "rulebookVersion": 1, "rule": "on_paid", "triggerType": "step", "eventId": "ev-1"},
		"thread":              map[string]any{"id": "th-1", "rulebook": "orders", "status": "active", "refs": map[string]any{"order_id": "ORD-1", "linkedThread:parent": "parent-1"}, "tags": []string{"vip"}, "steps": []any{map[string]any{"name": "payment_received", "status": "success", "context": map[string]any{}, "actor": "svc", "service": "pay", "at": "2026-12-11T00:00:00Z", "retries": 0}}},
		"heartbeatIntervalMs": 5000,
	})

	waitUntil(t, 2*time.Second, func() bool {
		completedMu.Lock()
		defer completedMu.Unlock()
		return completedMsg != nil
	}, "job_complete")

	if step1Ran.Load() {
		t.Fatal("step 1 should have been skipped from checkpoint")
	}
	if !step2Ran.Load() {
		t.Fatal("step 2 should have executed")
	}

	completedMu.Lock()
	gotResult := completedMsg["result"]
	gotSave, root := saveMsg, rootMsg
	completedMu.Unlock()

	if !reflect.DeepEqual(gotResult, map[string]any{"trackingNumber": "TRK-42"}) {
		t.Fatalf("unexpected job_complete result: %#v", gotResult)
	}
	if asString(root[FieldStepName]) != "fulfill_paid_order" {
		t.Fatalf("missing named step: %v", root)
	}
	if asString(gotSave[FieldStepName]) != "shipment_dispatched" {
		t.Fatalf("unexpected stepName: %v", gotSave[FieldStepName])
	}
	if !reflect.DeepEqual(gotSave["privateKeys"], []any{"reservationId"}) {
		t.Fatalf("unexpected privateKeys: %#v", gotSave["privateKeys"])
	}
	if asString(asMap(gotSave[FieldRefs])["tracking_no"]) != "TRK-42" {
		t.Fatalf("unexpected refs: %#v", gotSave[FieldRefs])
	}
}

func TestAppJobNonRetryableErrorAndGracefulShutdownRelease(t *testing.T) {
	var mu sync.Mutex
	var failMsg map[string]any
	var releaseMsg map[string]any

	eng := startMockAppJobEngine(t, func(send func(map[string]any), msg map[string]any) {
		reqID := asString(msg["requestId"])
		switch asString(msg[FieldAction]) {
		case ActionRegisterJobs:
			send(map[string]any{FieldAction: ActionRegisterJobs, FieldStatus: StatusSuccess, "requestId": reqID, "jobs": []string{"out_of_stock", "slow_worker"}})
		case ActionJobFail:
			mu.Lock()
			failMsg = msg
			mu.Unlock()
			send(map[string]any{FieldAction: ActionJobFail, FieldStatus: StatusSuccess, "requestId": reqID, "runId": msg["runId"]})
		case ActionJobRelease:
			mu.Lock()
			releaseMsg = msg
			mu.Unlock()
			send(map[string]any{FieldAction: ActionJobRelease, FieldStatus: StatusSuccess, "requestId": reqID, "runId": msg["runId"]})
		}
	})

	slowStarted := make(chan struct{})
	var slowCanceled atomic.Bool

	nonRetryJob := StepDefinition{
		TriggerOnly: true,
		Name:        "out_of_stock",
		Run: func(_ *TriggeredStepContext) (any, error) {
			return nil, NewNonRetryableError("Out of stock")
		},
	}
	slowJob := StepDefinition{
		TriggerOnly: true,
		Name:        "slow_worker",
		Run: func(ctx *TriggeredStepContext) (any, error) {
			close(slowStarted)
			select {
			case <-ctx.Context().Done():
				slowCanceled.Store(true)
				return nil, ctx.Context().Err()
			case <-time.After(5 * time.Second):
				return nil, nil
			}
		},
	}

	conn, err := Connect(context.Background(), eng.url, "test-key",
		WithServiceName("order-service"),
		WithSteps(nonRetryJob, slowJob),
		WithStepConcurrency(4),
	)
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}

	eng.push(map[string]any{FieldAction: ActionJobRun, "runId": "run-fail", "leaseToken": "tok-f", "job": "out_of_stock", "version": "1", "attempt": 1})
	eng.push(map[string]any{FieldAction: ActionJobRun, "runId": "run-slow", "leaseToken": "tok-s", "job": "slow_worker", "version": "1", "attempt": 1})

	waitUntil(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return failMsg != nil
	}, "job_fail")
	<-slowStarted

	mu.Lock()
	if asBool(failMsg["retryable"]) {
		t.Fatalf("expected retryable=false, got %#v", failMsg["retryable"])
	}
	if asString(failMsg["error"]) != "Out of stock" {
		t.Fatalf("expected error 'Out of stock', got %q", asString(failMsg["error"]))
	}
	mu.Unlock()

	shutCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := conn.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	mu.Lock()
	gotRelease := releaseMsg
	mu.Unlock()

	if gotRelease == nil {
		t.Fatal("expected job_release on graceful shutdown timeout")
	}
	if asString(gotRelease["runId"]) != "run-slow" || asString(gotRelease["leaseToken"]) != "tok-s" {
		t.Fatalf("unexpected release payload: %#v", gotRelease)
	}
	waitUntil(t, time.Second, slowCanceled.Load, "slow job context cancellation")
}

func TestAppJobHeartbeatLeaseLostCancelsRun(t *testing.T) {
	var completeOrFail atomic.Int32
	var hbCount atomic.Int32

	eng := startMockAppJobEngine(t, func(send func(map[string]any), msg map[string]any) {
		reqID := asString(msg["requestId"])
		switch asString(msg[FieldAction]) {
		case ActionRegisterJobs:
			send(map[string]any{FieldAction: ActionRegisterJobs, FieldStatus: StatusSuccess, "requestId": reqID, "jobs": []string{"hb_job"}})
		case ActionJobHeartbeat:
			hbCount.Add(1)
			send(map[string]any{FieldAction: ActionJobHeartbeat, FieldStatus: StatusError, FieldCode: "lease_lost", "requestId": reqID, "runId": msg["runId"], FieldMessage: "lease expired"})
		case ActionJobComplete, ActionJobFail:
			completeOrFail.Add(1)
			send(map[string]any{FieldAction: msg[FieldAction], FieldStatus: StatusSuccess, "requestId": reqID})
		}
	})

	stepErrCh := make(chan error, 1)
	hbJob := StepDefinition{
		TriggerOnly: true,
		Name:        "hb_job",
		Run: func(ctx *TriggeredStepContext) (any, error) {
			<-ctx.Context().Done()
			_, err := ctx.Step("after_loss", func(_ context.Context) (any, error) {
				return "never", nil
			})
			stepErrCh <- err
			return nil, err
		},
	}

	conn, err := Connect(context.Background(), eng.url, "test-key",
		WithServiceName("order-service"),
		WithSteps(hbJob),
	)
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer conn.Close()

	eng.push(map[string]any{
		FieldAction:           ActionJobRun,
		"runId":               "run-hb",
		"leaseToken":          "tok-hb",
		"job":                 "hb_job",
		"heartbeatIntervalMs": 25,
	})

	select {
	case err := <-stepErrCh:
		if !errors.Is(err, ErrJobLeaseLost) {
			t.Fatalf("expected ErrJobLeaseLost, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for lease_lost cancellation")
	}

	time.Sleep(50 * time.Millisecond)
	if hbCount.Load() == 0 {
		t.Fatal("expected at least one heartbeat")
	}
	if completeOrFail.Load() != 0 {
		t.Fatalf("expected no job_complete or job_fail after lease loss, got %d", completeOrFail.Load())
	}
}

func TestAppJobValidationConflictsAndConcurrencyLimit(t *testing.T) {
	if _, err := compileJob(&StepDefinition{Name: "no_flag", Run: func(*TriggeredStepContext) (any, error) { return nil, nil }}); err == nil {
		t.Fatal("expected TriggerOnly validation")
	}

	if _, err := Connect(context.Background(), "https://engine.test", "k", WithSteps(StepDefinition{TriggerOnly: true, Run: func(*TriggeredStepContext) (any, error) { return nil, nil }})); err == nil {
		t.Fatal("expected error for empty job name")
	}
	if _, err := Connect(context.Background(), "https://engine.test", "k", WithSteps(StepDefinition{TriggerOnly: true, Name: "no_run"})); err == nil {
		t.Fatal("expected error for nil Run")
	}

	j1 := StepDefinition{TriggerOnly: true, Name: "dup_job", Run: func(*TriggeredStepContext) (any, error) { return nil, nil }}
	j2 := StepDefinition{TriggerOnly: true, Name: "dup_job", Run: func(*TriggeredStepContext) (any, error) { return nil, nil }}
	if _, err := Connect(context.Background(), "https://engine.test", "k", WithSteps(j1, j2)); err == nil || !strings.Contains(err.Error(), "duplicate step name") {
		t.Fatalf("expected duplicate step name error, got %v", err)
	}

	// Engine name conflict rejects Connect()
	conflictEng := startMockAppJobEngine(t, func(send func(map[string]any), msg map[string]any) {
		if asString(msg[FieldAction]) == ActionRegisterJobs {
			send(map[string]any{
				FieldAction:  ActionRegisterJobs,
				FieldStatus:  StatusError,
				FieldCode:    "job_name_conflict",
				"requestId":  msg["requestId"],
				FieldMessage: `job "dup_job" is already defined as a hosted job`,
			})
		}
	})
	if _, err := Connect(context.Background(), conflictEng.url, "k", WithSteps(j1)); err == nil || !strings.Contains(err.Error(), "already defined as a hosted job") {
		t.Fatalf("expected conflict error from Connect, got %v", err)
	}

	// Concurrency limit releases overflow run immediately
	var mu sync.Mutex
	var released []string
	block := make(chan struct{})
	started := make(chan struct{})

	eng := startMockAppJobEngine(t, func(send func(map[string]any), msg map[string]any) {
		reqID := asString(msg["requestId"])
		switch asString(msg[FieldAction]) {
		case ActionRegisterJobs:
			send(map[string]any{FieldAction: ActionRegisterJobs, FieldStatus: StatusSuccess, "requestId": reqID, "jobs": []string{"one_at_a_time"}})
		case ActionJobRelease:
			mu.Lock()
			released = append(released, asString(msg["runId"]))
			mu.Unlock()
			send(map[string]any{FieldAction: ActionJobRelease, FieldStatus: StatusSuccess, "requestId": reqID})
		case ActionJobComplete:
			send(map[string]any{FieldAction: ActionJobComplete, FieldStatus: StatusSuccess, "requestId": reqID})
		}
	})

	oneJob := StepDefinition{
		TriggerOnly: true,
		Name:        "one_at_a_time",
		Run: func(_ *TriggeredStepContext) (any, error) {
			select {
			case <-started:
			default:
				close(started)
			}
			<-block
			return nil, nil
		},
	}
	factory := Create(&Config{
		EngineURL:       eng.url,
		APIKey:          "k",
		ServiceName:     "svc",
		Steps:           []StepDefinition{oneJob},
		StepConcurrency: 1,
	})
	conn, err := factory.Connect(context.Background())
	if err != nil {
		t.Fatalf("Factory.Connect failed: %v", err)
	}
	defer func() {
		close(block)
		_ = conn.Close()
	}()

	eng.push(map[string]any{FieldAction: ActionJobRun, "runId": "r1", "leaseToken": "t1", "job": "one_at_a_time"})
	<-started
	eng.push(map[string]any{FieldAction: ActionJobRun, "runId": "r2", "leaseToken": "t2", "job": "one_at_a_time"})

	waitUntil(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(released) == 1 && released[0] == "r2"
	}, "concurrency limit release")
}

func TestAppJobMessagesEncodeForGRPC(t *testing.T) {
	messages := []map[string]any{
		{
			FieldAction:   ActionRegisterJobs,
			"requestId":   "req-1",
			FieldService:  "order-service",
			"concurrency": 5,
			"jobs": []map[string]any{{
				FieldName:        "fulfill",
				"description":    "desc",
				"version":        "1",
				"inputSchema":    map[string]any{"type": "object"},
				"timeoutMs":      60000,
				"retryAttempts":  3,
				"retryBackoffMs": 1000,
			}},
		},
		{
			FieldAction:  ActionJobHeartbeat,
			"requestId":  "req-2",
			"runId":      "run-1",
			"leaseToken": "tok-1",
		},
		{
			FieldAction:   ActionJobStepLoad,
			"requestId":   "req-3",
			"runId":       "run-1",
			"leaseToken":  "tok-1",
			"seq":         1,
			FieldStepName: "reserve",
		},
		{
			FieldAction:        ActionJobStepSave,
			"requestId":        "req-4",
			"runId":            "run-1",
			"leaseToken":       "tok-1",
			"seq":              1,
			FieldStepName:      "reserve",
			"result":           map[string]any{"id": "res-1"},
			FieldContext:       map[string]any{"id": "res-1"},
			FieldRefs:          map[string]string{"reservation_id": "res-1"},
			"privateKeys":      []string{"secret"},
			"wrappedResult":    false,
			"hasCustomContext": false,
		},
		{
			FieldAction:        ActionJobStepSave,
			"requestId":        "req-5",
			"runId":            "run-1",
			"leaseToken":       "tok-1",
			"seq":              2,
			FieldStepName:      "void_step",
			"result":           nil,
			FieldContext:       map[string]any{"ok": true},
			"wrappedResult":    true,
			"hasCustomContext": false,
		},
		{
			FieldAction:  ActionJobComplete,
			"requestId":  "req-6",
			"runId":      "run-1",
			"leaseToken": "tok-1",
			"result":     map[string]any{"ok": true},
		},
		{
			FieldAction:  ActionJobFail,
			"requestId":  "req-7",
			"runId":      "run-1",
			"leaseToken": "tok-1",
			"error":      "boom",
			"retryable":  false,
		},
		{
			FieldAction:  ActionJobRelease,
			"requestId":  "req-8",
			"runId":      "run-1",
			"leaseToken": "tok-1",
			FieldReason:  "worker shutting down",
		},
	}

	for _, msg := range messages {
		method, req, err := grpcRequest(msg)
		if err != nil {
			t.Fatalf("grpcRequest(%s) failed: %v", msg[FieldAction], err)
		}
		if method == "" || req == nil {
			t.Fatalf("grpcRequest(%s) returned empty method/request", msg[FieldAction])
		}
	}
}
