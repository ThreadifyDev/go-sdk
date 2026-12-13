package threadify

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestConnect_Success(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	if !conn.IsConnected() {
		t.Error("expected IsConnected to be true")
	}

	// Verify the connect message was sent.
	sent := mt.getSent()
	if len(sent) == 0 {
		t.Fatal("expected at least one sent message")
	}
	if sent[0]["action"] != "connect" {
		t.Errorf("expected action 'connect', got %v", sent[0]["action"])
	}
	if sent[0]["apiKey"] != "test-api-key" {
		t.Errorf("expected apiKey 'test-api-key', got %v", sent[0]["apiKey"])
	}
	if sent[0]["serviceName"] != "test-service" {
		t.Errorf("expected serviceName 'test-service', got %v", sent[0]["serviceName"])
	}
}

func TestConnect_EmptyAPIKey(t *testing.T) {
	ctx := context.Background()
	_, err := Connect(ctx, "https://example.com", "",
		WithServiceName("service"),
	)
	if err == nil {
		t.Error("expected error for empty API key")
	}
}

func TestConnect_InvalidMaxInFlight(t *testing.T) {
	mt := newMockTransport()
	ctx := context.Background()

	_, err := Connect(ctx, "https://example.com", "key",
		WithServiceName("service"),
		WithMaxInFlight(200),
		WithDialer(&mockDialer{transport: mt}),
	)
	if err == nil {
		t.Error("expected error for maxInFlight > 100")
	}
}

func TestWithRequestTimeout(t *testing.T) {
	opts := (&ConnectOptions{}).withDefaults()
	WithRequestTimeout(250 * time.Millisecond)(&opts)

	if opts.RequestTimeout != 250*time.Millisecond {
		t.Fatalf("RequestTimeout = %v, want 250ms", opts.RequestTimeout)
	}
}

func TestConnect_ServerRejectsConnection(t *testing.T) {
	mt := newMockTransport()
	mt.enqueueResponse(map[string]any{
		"action":  "connect",
		"status":  "error",
		"message": "invalid API key",
	})

	ctx := context.Background()
	_, err := Connect(ctx, "https://example.com", "bad-key",
		WithServiceName("service"),
		WithDialer(&mockDialer{transport: mt}),
	)
	if err == nil {
		t.Error("expected error for rejected connection")
	}
	if err.Error() != "invalid API key" {
		t.Errorf("expected 'invalid API key', got %q", err.Error())
	}
}

func TestConnect_Timeout(t *testing.T) {
	mt := newMockTransport()
	// Don't enqueue any response — should timeout.

	ctx := context.Background()
	_, err := Connect(ctx, "https://example.com", "key",
		WithServiceName("service"),
		WithConnectTimeout(100*time.Millisecond),
		WithDialer(&mockDialer{transport: mt}),
	)
	if err == nil {
		t.Error("expected timeout error")
	}
}

func TestCreate(t *testing.T) {
	factory := Create(&Config{
		EngineURL:   "https://example.com",
		APIKey:      "test-key",
		ServiceName: "my-service",
	})

	if factory == nil {
		t.Fatal("expected factory to be non-nil")
	}
}

func TestConnect_RequiresEngineURL(t *testing.T) {
	ctx := context.Background()
	for _, engineURL := range []string{"", "   ", "engine.test", "ws://engine.test", "https://user:pw@engine.test"} {
		_, err := Connect(ctx, engineURL, "key", WithDialer(&mockDialer{transport: newMockTransport()}))
		if err == nil || !strings.Contains(err.Error(), "engineURL") {
			t.Errorf("Connect(%q) error = %v, want an engineURL error", engineURL, err)
		}
	}
	_, err := Create(&Config{APIKey: "key"}).Connect(ctx)
	if err == nil || !strings.Contains(err.Error(), "engineURL is required") {
		t.Errorf("factory without EngineURL: error = %v", err)
	}
}

func TestConnection_Start_NonRulebook(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	// Enqueue startThread response.
	mt.enqueueResponse(map[string]any{
		"action":   "startThread",
		"status":   "success",
		"threadId": "thread-123",
	})

	ctx := context.Background()
	thread, err := conn.Start(ctx, "")
	if err != nil {
		t.Fatalf("Start() error: %v", err)
	}

	if thread.ThreadID != "thread-123" {
		t.Errorf("expected threadId 'thread-123', got %q", thread.ThreadID)
	}
}

func TestConnection_Start_WithRulebook(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	mt.enqueueResponse(map[string]any{
		"action":   "startThread",
		"status":   "success",
		"threadId": "thread-456",
	})

	ctx := context.Background()
	thread, err := conn.Start(ctx, "", WithRulebook("order_flow"), WithService("merchant-service"))
	if err != nil {
		t.Fatalf("Start() error: %v", err)
	}

	if thread.ThreadID != "thread-456" {
		t.Errorf("expected threadId 'thread-456', got %q", thread.ThreadID)
	}

	// Verify the sent message includes rulebook and role.
	sent := mt.getSent()
	// The last sent message should be the startThread.
	startMsg := sent[len(sent)-1]
	if startMsg["rulebookName"] != "order_flow" {
		t.Errorf("expected rulebookName 'order_flow', got %v", startMsg["rulebookName"])
	}
	// Role should be derived from serviceName: "merchant-service" → "merchant"
	if startMsg["role"] != "merchant" {
		t.Errorf("expected role 'merchant', got %v", startMsg["role"])
	}
}

func TestConnection_Start_WithOptionalRulebookOption(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	mt.enqueueResponse(map[string]any{
		"action":   "startThread",
		"status":   "success",
		"threadId": "thread-457",
	})

	ctx := context.Background()
	thread, err := conn.Start(ctx, "Order Processing Label", WithRulebook("order_flow"), WithService("merchant-service"))
	if err != nil {
		t.Fatalf("Start() error: %v", err)
	}

	if thread.ThreadID != "thread-457" {
		t.Errorf("expected threadId 'thread-457', got %q", thread.ThreadID)
	}

	sent := mt.getSent()
	startMsg := sent[len(sent)-1]
	if startMsg["rulebookName"] != "order_flow" {
		t.Errorf("expected rulebookName 'order_flow', got %v", startMsg["rulebookName"])
	}
	refs, ok := startMsg["refs"].(map[string]any)
	if !ok {
		t.Fatalf("expected refs map on start message, got %T", startMsg["refs"])
	}
	if refs["label"] != "Order Processing Label" {
		t.Errorf("expected label 'Order Processing Label', got %v", refs["label"])
	}
}

func TestConnection_Start_PopulatesThreadRefs(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	mt.enqueueResponse(map[string]any{
		"action":   "startThread",
		"status":   "success",
		"threadId": "thread-459",
	})

	ctx := context.Background()
	thread, err := conn.Start(ctx, "Order Processing Label",
		WithRulebook("order_flow"),
		WithRefs(map[string]any{
			"orderId": "ORD-123",
			"attempt": 2,
		}),
	)
	if err != nil {
		t.Fatalf("Start() error: %v", err)
	}

	if thread.Refs["orderId"] != "ORD-123" {
		t.Errorf("expected orderId ref to be populated, got %q", thread.Refs["orderId"])
	}
	if thread.Refs["attempt"] != "2" {
		t.Errorf("expected attempt ref to be stringified, got %q", thread.Refs["attempt"])
	}
}

func TestConnection_Start_OptionsOnly(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	mt.enqueueResponse(map[string]any{
		"action":   "startThread",
		"status":   "success",
		"threadId": "thread-458",
	})

	ctx := context.Background()
	thread, err := conn.Start(ctx, "Standalone Thread", WithService("merchant-service"))
	if err != nil {
		t.Fatalf("Start() error: %v", err)
	}

	if thread.ThreadID != "thread-458" {
		t.Errorf("expected threadId 'thread-458', got %q", thread.ThreadID)
	}

	sent := mt.getSent()
	startMsg := sent[len(sent)-1]
	if _, ok := startMsg["rulebookName"]; ok {
		t.Errorf("did not expect rulebookName in start message, got %v", startMsg["rulebookName"])
	}
	if _, ok := startMsg["role"]; ok {
		t.Errorf("did not expect role in start message without rulebook, got %v", startMsg["role"])
	}
}

func TestConnection_Start_NotConnected(t *testing.T) {
	conn, _ := newTestConnection(t)
	_ = conn.Close()

	ctx := context.Background()
	_, err := conn.Start(ctx, "")
	if err == nil {
		t.Error("expected error when not connected")
	}
}

func joinTestThread(t *testing.T, conn *Connection, mt *mockTransport, response map[string]any, opts ...JoinOption) (*ThreadInstance, error) {
	t.Helper()
	after := len(mt.getSent())
	results := make(chan threadResult, 1)
	go func() {
		thread, err := conn.Join(context.Background(), opts...)
		results <- threadResult{thread, err}
	}()
	req := nextParityRequest(t, mt, ActionJoinThread, after)
	reply := make(map[string]any, len(response)+2)
	for k, v := range response {
		reply[k] = v
	}
	if _, hasAction := reply["action"]; !hasAction {
		reply["action"] = ActionJoinThread
	}
	reply["requestId"] = req["requestId"]
	mt.enqueueResponse(reply)
	res := <-results
	return res.thread, res.err
}

func TestConnection_Join_DirectJoin(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	thread, err := joinTestThread(t, conn, mt, map[string]any{
		"action":     "joinThread",
		"status":     "success",
		"threadId":   "thread-789",
		"role":       "logistics",
		"rulebookId": "rulebook-001",
		"refs": map[string]any{
			"orderId": "ORD-123",
		},
	}, WithJoinThreadID("thread-789"), WithJoinRole("logistics"))
	if err != nil {
		t.Fatalf("Join() error: %v", err)
	}

	if thread.ThreadID != "thread-789" {
		t.Errorf("expected threadId 'thread-789', got %q", thread.ThreadID)
	}
	if thread.Role != "logistics" {
		t.Errorf("expected role 'logistics', got %q", thread.Role)
	}
	if thread.Refs["orderId"] != "ORD-123" {
		t.Errorf("expected ref orderId 'ORD-123', got %q", thread.Refs["orderId"])
	}
}

func TestConnection_Join_TokenJoin(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	// Token must be >50 chars to trigger token-based join.
	// dummyJWTToken is used to trigger token-based join.
	dummyJWTToken := "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJ0aHJlYWRJZCI6InRocmVhZC0xMjMiLCJyb2xlIjoibG9naXN0aWNzIn0.abcdef" // #nosec G101
	thread, err := joinTestThread(t, conn, mt, map[string]any{
		"action":   "joinThread",
		"status":   "success",
		"threadId": "thread-token-123",
		"role":     "logistics",
	}, WithJoinToken(dummyJWTToken))
	if err != nil {
		t.Fatalf("Join() error: %v", err)
	}

	if thread.ThreadID != "thread-token-123" {
		t.Errorf("expected threadId 'thread-token-123', got %q", thread.ThreadID)
	}

	// Verify threadToken was sent.
	sent := mt.getSent()
	joinMsg := sent[len(sent)-1]
	if joinMsg["threadToken"] != dummyJWTToken {
		t.Error("expected threadToken in sent message")
	}
}

func TestConnection_Join_EmptyTokenOrID(t *testing.T) {
	conn, _ := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	ctx := context.Background()
	_, err := conn.Join(ctx)
	if err == nil {
		t.Error("expected error for empty tokenOrThreadId")
	}
}

func TestConnection_Join_RejectsBothTokenAndThreadID(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	before := len(mt.getSent())
	_, err := conn.Join(context.Background(), WithJoinToken("hdr.pay.sig"), WithJoinThreadID("thread-1"))
	if err == nil {
		t.Fatal("expected error when both WithJoinToken and WithJoinThreadID are provided")
	}
	if !strings.Contains(err.Error(), "WithJoinToken") || !strings.Contains(err.Error(), "WithJoinThreadID") {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(mt.getSent()) != before {
		t.Fatal("must not send a WebSocket message when both join options are set")
	}
}

func TestConnection_Join_InvalidParams(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	// Since role is now optional, joining just by short ID should succeed
	_, err := joinTestThread(t, conn, mt, map[string]any{
		"action":   "joinThread",
		"status":   "success",
		"threadId": "short-id",
		"role":     "participant", // mock backend auto-resolved role
	}, WithJoinThreadID("short-id"))
	if err != nil {
		t.Errorf("expected success for short ID without role, got: %v", err)
	}
}

func TestConnection_Join_InviteRequiredError(t *testing.T) {
	for _, action := range []string{ActionJoinThread, "error"} {
		t.Run("action="+action, func(t *testing.T) {
			conn, mt := newTestConnection(t)
			defer func() { _ = conn.Close() }()

			_, err := joinTestThread(t, conn, mt, map[string]any{
				"action":  action,
				"status":  "error",
				"code":    ErrCodeInviteRequired,
				"message": "Joining another team's thread requires an invite token",
			}, WithJoinThreadID("other-team-thread"), WithJoinRole("supplier"))
			if err == nil {
				t.Fatal("expected error for cross-team join without invite token")
			}

			var reqErr *RequestError
			if !errors.As(err, &reqErr) {
				t.Fatalf("expected *RequestError, got %T (%v)", err, err)
			}
			if reqErr.Code != ErrCodeInviteRequired {
				t.Errorf("Code = %q, want %q", reqErr.Code, ErrCodeInviteRequired)
			}
			if !strings.Contains(strings.ToLower(reqErr.Message), "invite token") {
				t.Errorf("Message = %q, want mention of invite token", reqErr.Message)
			}
			if reqErr.Response["code"] != ErrCodeInviteRequired {
				t.Errorf("Response[code] = %v, want %q", reqErr.Response["code"], ErrCodeInviteRequired)
			}
		})
	}

	t.Run("default message when omitted", func(t *testing.T) {
		conn, mt := newTestConnection(t)
		defer func() { _ = conn.Close() }()

		_, err := joinTestThread(t, conn, mt, map[string]any{
			"action": ActionJoinThread,
			"status": "error",
			"code":   ErrCodeInviteRequired,
		}, WithJoinThreadID("other-team-thread"))
		var reqErr *RequestError
		if !errors.As(err, &reqErr) {
			t.Fatalf("expected *RequestError, got %T (%v)", err, err)
		}
		if reqErr.Code != ErrCodeInviteRequired {
			t.Errorf("Code = %q, want %q", reqErr.Code, ErrCodeInviteRequired)
		}
		if !strings.Contains(strings.ToLower(reqErr.Error()), "invite token") {
			t.Errorf("Error() = %q, want mention of invite token", reqErr.Error())
		}
	})
}

func TestConnection_Join_ConcurrentCorrelationAndErrorIsolation(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	resA := make(chan threadResult, 1)
	resB := make(chan threadResult, 1)

	after := len(mt.getSent())
	go func() {
		th, err := conn.Join(context.Background(), WithJoinThreadID("thread-a"), WithJoinRole("buyer"))
		resA <- threadResult{th, err}
	}()
	reqA := nextParityRequest(t, mt, ActionJoinThread, after)

	after = len(mt.getSent())
	go func() {
		th, err := conn.Join(context.Background(), WithJoinThreadID("thread-b"), WithJoinRole("seller"))
		resB <- threadResult{th, err}
	}()
	reqB := nextParityRequest(t, mt, ActionJoinThread, after)

	if reqA["requestId"] == reqB["requestId"] {
		t.Fatal("concurrent Join requests must use distinct requestIds")
	}

	// Unrelated errors (uncorrelated and mismatched requestId) must not affect either Join.
	mt.enqueueResponse(map[string]any{"action": "error", "status": "error", "message": "unrelated global error"})
	mt.enqueueResponse(map[string]any{"action": "error", "requestId": "other-req", "status": "error", "message": "other request failed"})

	// Out-of-order responses: B finishes before A.
	parityReply(mt, reqB, map[string]any{"threadId": "thread-b", "role": "seller", "accessLevel": "participant"})
	gotB := <-resB
	if gotB.err != nil || gotB.thread.ThreadID != "thread-b" || gotB.thread.Role != "seller" {
		t.Fatalf("unexpected join B result: %+v", gotB)
	}

	select {
	case unexpected := <-resA:
		t.Fatalf("join A should still be pending, got %+v", unexpected)
	default:
	}

	parityReply(mt, reqA, map[string]any{"threadId": "thread-a", "role": "buyer", "accessLevel": "participant"})
	gotA := <-resA
	if gotA.err != nil || gotA.thread.ThreadID != "thread-a" || gotA.thread.Role != "buyer" {
		t.Fatalf("unexpected join A result: %+v", gotA)
	}
}

func TestConnection_EventParsing(t *testing.T) {
	tests := []struct {
		event      string
		wantSource string
		wantType   string
	}{
		{"step.success", "step", "success"},
		{"step.failed", "step", "failed"},
		{"rule.violated", "rule", "violated"},
		{"rule.passed", "rule", "passed"},
		{"step.*", "step", "*"},
		{"rule.*", "rule", "*"},
		{"*", "*", "*"},
	}

	for _, tt := range tests {
		t.Run(tt.event, func(t *testing.T) {
			source, eventType := parseEvent(tt.event)
			if source != tt.wantSource {
				t.Errorf("parseEvent(%q) source = %q, want %q", tt.event, source, tt.wantSource)
			}
			if eventType != tt.wantType {
				t.Errorf("parseEvent(%q) type = %q, want %q", tt.event, eventType, tt.wantType)
			}
		})
	}
}

func TestBuildEventTypes(t *testing.T) {
	tests := []struct {
		source   string
		eType    string
		expected []string
	}{
		{"*", "*", []string{"step.success", "step.failed", "rule.passed", "rule.violated"}},
		{"step", "*", []string{"step.success", "step.failed"}},
		{"rule", "*", []string{"rule.passed", "rule.violated"}},
		{"step", "success", []string{"step.success"}},
		{"rule", "violated", []string{"rule.violated"}},
	}

	for _, tt := range tests {
		t.Run(tt.source+"."+tt.eType, func(t *testing.T) {
			got := buildEventTypes(tt.source, tt.eType)
			if len(got) != len(tt.expected) {
				t.Errorf("buildEventTypes(%q, %q) = %v, want %v", tt.source, tt.eType, got, tt.expected)
				return
			}
			// Check all expected are present.
			gotMap := make(map[string]bool)
			for _, g := range got {
				gotMap[g] = true
			}
			for _, e := range tt.expected {
				if !gotMap[e] {
					t.Errorf("buildEventTypes missing %q", e)
				}
			}
		})
	}
}

func TestMergeUnique(t *testing.T) {
	tests := []struct {
		name    string
		a, b    []string
		wantLen int
	}{
		{"no overlap", []string{"a", "b"}, []string{"c", "d"}, 4},
		{"full overlap", []string{"a", "b"}, []string{"a", "b"}, 2},
		{"partial overlap", []string{"a", "b"}, []string{"b", "c"}, 3},
		{"empty a", []string{}, []string{"a"}, 1},
		{"both empty", []string{}, []string{}, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := mergeUnique(tt.a, tt.b)
			if len(result) != tt.wantLen {
				t.Errorf("mergeUnique(%v, %v) len = %d, want %d", tt.a, tt.b, len(result), tt.wantLen)
			}
		})
	}
}

func TestSameElements(t *testing.T) {
	tests := []struct {
		name   string
		a, b   []string
		expect bool
	}{
		{"same order", []string{"a", "b"}, []string{"a", "b"}, true},
		{"different order", []string{"b", "a"}, []string{"a", "b"}, true},
		{"different length", []string{"a"}, []string{"a", "b"}, false},
		{"different elements", []string{"a", "c"}, []string{"a", "b"}, false},
		{"both empty", []string{}, []string{}, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := sameElements(tt.a, tt.b)
			if result != tt.expect {
				t.Errorf("sameElements(%v, %v) = %v, want %v", tt.a, tt.b, result, tt.expect)
			}
		})
	}
}

func TestConnection_Subscribe_Unsubscribe(t *testing.T) {
	conn, transport := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	ctx := context.Background()
	err := conn.Subscribe(ctx, "step.success", "order_placed", func(n *Notification) {
		_ = n // handler registered
	})
	if err != nil {
		t.Fatalf("Subscribe() error: %v", err)
	}
	sent := transport.getSent()
	var filter []string
	for _, message := range sent {
		if message[FieldAction] == ActionSubscribe {
			filter, _ = message[FieldEventTypes].([]string)
		}
	}
	if !sameElements(filter, []string{"step.success"}) {
		t.Fatalf("Engine subscription filter = %#v", sent)
	}

	// Verify handler is registered.
	val, ok := conn.notificationHandlers.Load("step.success:order_placed")
	if !ok {
		t.Fatal("expected handler to be registered")
	}
	hl := val.(*handlerList)
	hl.mu.RLock()
	if len(hl.handlers) != 1 {
		t.Errorf("expected 1 handler, got %d", len(hl.handlers))
	}
	hl.mu.RUnlock()

	// Unsubscribe should remove the handler.
	err = conn.Unsubscribe(ctx, "step.success", "order_placed")
	if err != nil {
		t.Fatalf("Unsubscribe() error: %v", err)
	}

	_, ok = conn.notificationHandlers.Load("step.success:order_placed")
	if ok {
		t.Error("expected handler to be removed after Unsubscribe()")
	}
}

func TestConnection_HandleNotification_Deduplication(t *testing.T) {
	conn, _ := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	callCount := 0

	ctx := context.Background()
	err := conn.Subscribe(ctx, "step.success", "order_placed", func(_ *Notification) {
		callCount++
	})
	if err != nil {
		t.Fatalf("Subscribe() error: %v", err)
	}

	notifData := map[string]any{
		"notificationId":   "notif-001",
		"threadId":         "thread-123",
		"stepName":         "order_placed",
		"source":           "step",
		"notificationType": "step.success",
		"status":           "passed",
		"stepStatus":       "success",
		"severity":         "info",
		"message":          "Step completed",
	}

	// Handle the same notification twice.
	conn.handleNotification(notifData, "ack-token-1")
	conn.handleNotification(notifData, "ack-token-1")

	// Handler should only be called once due to deduplication.
	if callCount != 1 {
		t.Errorf("expected handler called 1 time, got %d", callCount)
	}
}

func TestConnection_Subscribe_AcceptsRulebookThreadEventSpelling(t *testing.T) {
	conn, _ := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	ctx := context.Background()
	called := 0
	if err := conn.Subscribe(ctx, "$thread.completed", "", func(_ *Notification) { called++ }); err != nil {
		t.Fatalf("Subscribe() error: %v", err)
	}
	if _, ok := conn.notificationHandlers.Load("thread.completed:global"); !ok {
		t.Fatal(`"$thread.completed" should register as "thread.completed"`)
	}

	conn.handleNotification(map[string]any{
		"notificationId":   "notif-thread-1",
		"threadId":         "thread-123",
		"stepName":         "global",
		"source":           "thread",
		"notificationType": "thread.completed",
	}, "ack-token-thread")
	if called != 1 {
		t.Errorf("expected handler called once, got %d", called)
	}

	if err := conn.Unsubscribe(ctx, "$thread.completed", ""); err != nil {
		t.Fatalf("Unsubscribe() error: %v", err)
	}
	if _, ok := conn.notificationHandlers.Load("thread.completed:global"); ok {
		t.Error(`Unsubscribe("$thread.completed") should remove the handler`)
	}
}

func TestConnection_GlobalStepNotification(t *testing.T) {
	conn, _ := newTestConnection(t)
	defer func() { _ = conn.Close() }()
	called := 0
	if err := conn.Subscribe(context.Background(), "step.success", "", func(*Notification) { called++ }); err != nil {
		t.Fatal(err)
	}
	conn.handleNotification(map[string]any{"notificationId": "global-step", "threadId": "thread", "stepName": "arbitrary", "source": "step", "notificationType": "step.success"}, "ack-token")
	if called != 1 {
		t.Fatalf("global handler calls = %d", called)
	}
}
