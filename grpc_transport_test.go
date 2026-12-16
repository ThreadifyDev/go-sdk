package threadify

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ThreadifyDev/go-sdk/internal/sdkpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/structpb"
)

type grpcTestCall struct {
	method   string
	fields   map[string]any
	deadline time.Duration
}
type grpcTestEngine struct {
	mu            sync.Mutex
	calls         []grpcTestCall
	push          chan *sdkpb.OperationResponse
	waitStarted   chan struct{}
	waitCancelled chan struct{}
	blockedOnce   sync.Once
	cancelledOnce sync.Once
	closed        chan struct{}
	closeOnce     sync.Once
	hangClose     bool
	respond       func(context.Context, string, map[string]any) (*sdkpb.OperationResponse, error)
}

func grpcTestResponse(fields map[string]any) *sdkpb.OperationResponse {
	data, err := structpb.NewStruct(fields)
	if err != nil {
		panic(err)
	}
	return &sdkpb.OperationResponse{Status: asString(fields["status"]), Data: data}
}

func newGRPCTestEngine(t *testing.T, prefix string) (string, *grpcTestEngine) {
	t.Helper()
	engine := &grpcTestEngine{push: make(chan *sdkpb.OperationResponse, 8), waitStarted: make(chan struct{}), waitCancelled: make(chan struct{}), closed: make(chan struct{})}
	service := (&sdkpb.OperationResponse{}).ProtoReflect().Descriptor().ParentFile().Services().ByName("ThreadifyService")
	desc := grpc.ServiceDesc{ServiceName: strings.TrimPrefix(prefix, "/")}
	if desc.ServiceName != "" {
		desc.ServiceName += "/"
	}
	desc.ServiceName += grpcService
	desc.HandlerType = (*interface{})(nil)
	for i := 0; i < service.Methods().Len(); i++ {
		method := service.Methods().Get(i)
		name := string(method.Name())
		if name == "Watch" {
			continue
		}
		desc.Methods = append(desc.Methods, grpc.MethodDesc{MethodName: name, Handler: func(_ any, ctx context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			request := dynamicpb.NewMessage(method.Input())
			if err := decode(request); err != nil {
				return nil, err
			}
			raw, err := protojson.Marshal(request)
			if err != nil {
				return nil, err
			}
			fields := map[string]any{}
			if err = json.Unmarshal(raw, &fields); err != nil {
				return nil, err
			}
			return engine.unary(ctx, name, fields)
		}})
	}
	desc.Streams = []grpc.StreamDesc{{StreamName: "Watch", ServerStreams: true, Handler: func(_ any, stream grpc.ServerStream) error {
		if err := stream.RecvMsg(&sdkpb.EmptyRequest{}); err != nil {
			return err
		}
		if err := engine.authenticate(stream.Context()); err != nil {
			return err
		}
		if err := stream.SendMsg(grpcTestResponse(map[string]any{"action": "ready", "status": "success"})); err != nil {
			return err
		}
		for {
			select {
			case value := <-engine.push:
				if err := stream.SendMsg(value); err != nil {
					return err
				}
			case <-stream.Context().Done():
				return stream.Context().Err()
			case <-engine.closed:
				return nil
			}
		}
	}}}
	server := grpc.NewServer()
	server.RegisterService(&desc, engine)
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	return "http://" + listener.Addr().String() + prefix, engine
}

func (e *grpcTestEngine) authenticate(ctx context.Context) error {
	md, _ := metadata.FromIncomingContext(ctx)
	if values := md.Get("x-threadify-session"); len(values) != 1 || values[0] != "session-for-this-engine" {
		return status.Error(codes.Unauthenticated, "unknown session; route to the Engine that accepted Connect")
	}
	return nil
}

func (e *grpcTestEngine) unary(ctx context.Context, method string, fields map[string]any) (*sdkpb.OperationResponse, error) {
	remaining := time.Duration(0)
	if deadline, ok := ctx.Deadline(); ok {
		remaining = time.Until(deadline)
	}
	e.mu.Lock()
	e.calls = append(e.calls, grpcTestCall{method, fields, remaining})
	respond := e.respond
	e.mu.Unlock()
	if method == "Connect" {
		if respond != nil {
			if response, err := respond(ctx, method, fields); response != nil || err != nil {
				return response, err
			}
		}
		if fields["apiKey"] != "test-api-key" {
			return nil, status.Error(codes.Unauthenticated, "invalid API key")
		}
		response := grpcTestResponse(map[string]any{"action": "connect", "status": "success"})
		response.SessionId = "session-for-this-engine"
		return response, nil
	}
	if err := e.authenticate(ctx); err != nil {
		return nil, err
	}
	if respond != nil {
		response, err := respond(ctx, method, fields)
		if response != nil || err != nil {
			return response, err
		}
	}
	response := map[string]any{"status": "success", "requestId": firstNonEmpty(asString(fields["requestId"]), "server-generated-request-id")}
	switch method {
	case "StartThread":
		response["action"], response["threadId"], response["threadKey"] = "startThread", "thread-123", fields["threadKey"]
		response["refs"], response["tags"] = fields["refs"], fields["tags"]
		response["label"], response["rulebookName"], response["role"] = fields["label"], fields["rulebookName"], fields["role"]
		if asString(fields["rulebookName"]) != "" {
			response["rulebookId"], response["rulebookVersion"] = "book-123", float64(3)
		}
	case "RecordThreadEvent":
		response["action"], response["threadId"], response["stepId"] = "recordThreadEvent", "thread-123", "event-123"
		response["threadKey"] = fields["threadKey"]
		if asBool(fields["waitFor"]) {
			response["validation"] = map[string]any{"action": "recordThreadEvent", "status": "success", "decision": "passed", "stepId": "event-123"}
		}
	case "AddRefs":
		response["action"], response["threadId"] = "addRefs", "thread-123"
	case "WaitFor":
		if fields["stepName"] == "blocked" {
			e.blockedOnce.Do(func() { close(e.waitStarted) })
			<-ctx.Done()
			e.cancelledOnce.Do(func() { close(e.waitCancelled) })
			return nil, ctx.Err()
		}
		response["action"], response["decision"], response["stepId"] = "waitFor", "passed", "event-123"
	case "Can":
		response["action"], response["decision"], response["invocationId"] = "can", "allowed", fields["invocationId"]
		response["threadId"], response["stepName"] = fields["threadId"], fields["stepName"]
		if asBool(fields["cancel"]) {
			response["decision"] = "cancelled"
		}
	case "InviteParty":
		response["action"], response["threadToken"] = "inviteParty", "signed.invite.token"
		response["role"], response["accessLevel"], response["expiresAt"] = fields["role"], fields["accessLevel"], float64(1800000000)
	case "JoinThread":
		response["action"], response["threadId"], response["accessLevel"] = "joinThread", "thread-123", "observer"
		response["role"] = firstNonEmpty(asString(fields["role"]), "reviewer")
	case "CloseThread":
		response["action"], response["threadStatus"] = "threadEnd", fields["status"]
		response["closedAt"] = "2026-12-12T00:00:00Z"
	case "CloseConnection":
		e.mu.Lock()
		hang := e.hangClose
		e.mu.Unlock()
		if hang {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		response["action"] = "closeConnection"
		e.closeOnce.Do(func() { close(e.closed) })
	}
	return grpcTestResponse(response), nil
}

func (e *grpcTestEngine) setResponder(respond func(context.Context, string, map[string]any) (*sdkpb.OperationResponse, error)) {
	e.mu.Lock()
	e.respond = respond
	e.mu.Unlock()
}

func (e *grpcTestEngine) all(method string) []grpcTestCall {
	e.mu.Lock()
	defer e.mu.Unlock()
	var result []grpcTestCall
	for _, call := range e.calls {
		if call.method == method {
			result = append(result, call)
		}
	}
	return result
}

func (e *grpcTestEngine) find(method string) (grpcTestCall, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, call := range e.calls {
		if call.method == method {
			return call, true
		}
	}
	return grpcTestCall{}, false
}

func TestGRPCSDKTypedOperationsAndProxyPrefix(t *testing.T) {
	url, engine := newGRPCTestEngine(t, "/proxy/customer")
	conn, err := Connect(context.Background(), url, "test-api-key", WithServiceName("orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	thread, err := conn.Thread(context.Background(), "order:123", ThreadOptions{Refs: map[string]string{"customer": "42"}, Tags: []string{"test"}})
	if err != nil {
		t.Fatal(err)
	}
	if thread.ThreadID != "thread-123" || thread.Refs["customer"] != "42" {
		t.Fatalf("unexpected thread: %#v", thread)
	}
	result, err := thread.Step("paid").RunWithResult(context.Background(), func(sc *StepContext) error {
		sc.AddContext(map[string]any{"amount": 42})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.StepID != "event-123" {
		t.Fatalf("step result = %#v", result)
	}
	call, ok := engine.find("RecordThreadEvent")
	if !ok || asMap(call.fields["context"])["amount"] != "42" {
		t.Fatalf("typed event context = %#v", call)
	}
	if conn.graphqlURL != url+"/graphql" {
		t.Fatalf("GraphQL path = %s", conn.graphqlURL)
	}
	if err := thread.AddRefs(context.Background(), map[string]string{"receipt": "r-1"}); err != nil {
		t.Fatalf("legacy AddRefs lost the unary reply: %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := engine.find("CloseConnection"); !ok {
		t.Fatal("Close did not release the Engine session")
	}
}

func TestGRPCConcurrentWaitCancellationKeepsSession(t *testing.T) {
	url, engine := newGRPCTestEngine(t, "")
	conn, err := Connect(context.Background(), url, "test-api-key")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	thread, err := conn.Thread(context.Background(), "order:123")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := thread.WaitFor(ctx, "blocked", nil); done <- err }()
	select {
	case <-engine.waitStarted:
	case <-time.After(time.Second):
		t.Fatal("wait RPC did not start")
	}
	if _, err := conn.Thread(context.Background(), "order:other"); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancellation error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled wait did not return")
	}
	select {
	case <-engine.waitCancelled:
	case <-time.After(time.Second):
		t.Fatal("server RPC context was not cancelled")
	}
	if !conn.IsConnected() {
		t.Fatal("cancelling one RPC closed the session")
	}
}

func TestGRPCNotificationsUseSeparateUnaryAcknowledgements(t *testing.T) {
	url, engine := newGRPCTestEngine(t, "")
	conn, err := Connect(context.Background(), url, "test-api-key")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	received := make(chan *Notification, 1)
	if err := conn.Subscribe(context.Background(), "step.success", "paid", func(n *Notification) { received <- n }); err != nil {
		t.Fatal(err)
	}
	subscribe, ok := engine.find("Subscribe")
	if !ok || len(asSlice(subscribe.fields["eventTypes"])) != 1 || asSlice(subscribe.fields["eventTypes"])[0] != "step.success" {
		t.Fatalf("typed subscription filter = %#v", subscribe.fields)
	}
	engine.push <- grpcTestResponse(map[string]any{"action": "notification", "ackToken": "receipt-secret", "notification": map[string]any{"notificationId": "n-1", "threadId": "thread-123", "stepName": "paid", "source": "execution", "notificationType": "step.success", "stepStatus": "success"}})
	select {
	case notification := <-received:
		if err := notification.Ack(); err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("notification was not delivered")
	}
	ack, ok := engine.find("AcknowledgeNotification")
	if !ok || ack.fields["notification_id"] != "n-1" || ack.fields["ack_token"] != "receipt-secret" {
		t.Fatalf("typed ACK = %#v", ack)
	}
}

func TestGRPCSendRetainsCorrelatedRequestUntilReply(t *testing.T) {
	url, _ := newGRPCTestEngine(t, "")
	transport, err := newGRPCTransport(url, time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer transport.Close()
	if err := transport.Send(map[string]any{"action": "connect", "apiKey": "test-api-key"}); err != nil {
		t.Fatal(err)
	}
	if _, err := transport.Recv(); err != nil {
		t.Fatal(err)
	}
	if err := transport.Send(map[string]any{"action": "thread", "threadKey": "order:123", "requestId": "request-1"}); err != nil {
		t.Fatal(err)
	}
	reply := make(chan map[string]any, 1)
	go func() { msg, _ := transport.Recv(); reply <- msg }()
	select {
	case message := <-reply:
		if message["threadId"] != "thread-123" || message["requestId"] != "request-1" {
			t.Fatalf("reply = %#v", message)
		}
	case <-time.After(time.Second):
		t.Fatal("Send cancelled its asynchronous call before a reply")
	}
}

func TestGRPCRejectedCredentialsDoNotFallbackOrReplay(t *testing.T) {
	url, engine := newGRPCTestEngine(t, "")
	if _, err := Connect(context.Background(), url, "wrong-key"); status.Code(errors.Unwrap(err)) != codes.Unauthenticated {
		t.Fatalf("expected gRPC Unauthenticated, got %v", err)
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if len(engine.calls) != 1 || engine.calls[0].method != "Connect" {
		t.Fatalf("calls = %#v", engine.calls)
	}
}

func TestGRPCOptionsValidateBeforeDial(t *testing.T) {
	for _, badURL := range []string{"", "ws://localhost", "wss://localhost", "http://localhost:99999", "https://user:pass@localhost"} {
		if _, err := Connect(context.Background(), badURL, "key"); err == nil {
			t.Fatalf("invalid engine URL %q accepted", badURL)
		}
	}
	if _, err := Connect(context.Background(), "http://localhost", "key", WithMaxInFlight(200)); err == nil {
		t.Fatal("invalid maxInFlight accepted")
	}
	if _, err := Connect(context.Background(), "http://localhost", "key", WithRequestTimeout(-time.Second)); err == nil {
		t.Fatal("negative requestTimeout accepted")
	}
	factory := Create(&Config{EngineURL: "http://localhost/proxy", APIKey: "key", ServiceName: "orders", RequestTimeout: 2 * time.Second})
	opts, err := resolveConnectOptions(factory.config.EngineURL, factory.connectOptions())
	if err != nil || opts.graphqlURL != "http://localhost/proxy/graphql" || opts.ServiceName != "orders" || opts.RequestTimeout != 2*time.Second {
		t.Fatalf("factory options = %#v, %v", opts, err)
	}
}

func TestGRPCShutdownRespectsCallerDeadline(t *testing.T) {
	url, engine := newGRPCTestEngine(t, "")
	engine.mu.Lock()
	engine.hangClose = true
	engine.mu.Unlock()
	conn, err := Connect(context.Background(), url, "test-api-key")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	started := time.Now()
	if err := conn.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed > 300*time.Millisecond {
		t.Fatalf("Shutdown exceeded caller deadline: %v", elapsed)
	}
	if conn.IsConnected() {
		t.Fatal("shutdown left session connected")
	}
}

func TestGRPCWatchFailureClosesChannelWithoutReconnect(t *testing.T) {
	url, engine := newGRPCTestEngine(t, "")
	conn, err := Connect(context.Background(), url, "test-api-key")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	engine.closeOnce.Do(func() { close(engine.closed) })
	select {
	case <-conn.stopCh:
	case <-time.After(time.Second):
		t.Fatal("Watch EOF did not close the SDK connection")
	}
	transport := conn.transport.(*grpcTransport)
	_ = transport.closeChannel()
	if transport.channel.GetState() != connectivity.Shutdown {
		t.Fatal("failed delivery stream leaked its channel")
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	connects := 0
	for _, call := range engine.calls {
		if call.method == "Connect" {
			connects++
		}
	}
	if connects != 1 {
		t.Fatalf("session was replayed %d times", connects)
	}
}

func waitPendingCleared(t *testing.T, transport *grpcTransport, id string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		transport.mu.Lock()
		_, exists := transport.pending[id]
		transport.mu.Unlock()
		if !exists {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("pending request %q was not cleaned up", id)
}

func TestGRPCSendContextEnqueuesAsyncUnaryErrorWithUnboundedContext(t *testing.T) {
	t.Run("enqueues non-timeout gRPC error on unbounded context", func(t *testing.T) {
		url, engine := newGRPCTestEngine(t, "")
		engine.setResponder(func(_ context.Context, method string, _ map[string]any) (*sdkpb.OperationResponse, error) {
			if method == "StartThread" {
				return nil, status.Error(codes.ResourceExhausted, "quota exceeded")
			}
			return nil, nil
		})
		transport, err := newGRPCTransport(url, time.Second, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer transport.Close()
		if err := transport.Send(map[string]any{"action": "connect", "apiKey": "test-api-key"}); err != nil {
			t.Fatal(err)
		}
		if _, err := transport.Recv(); err != nil {
			t.Fatal(err)
		}
		if err := transport.SendContext(context.Background(), map[string]any{"action": "thread", "threadKey": "order:123", "requestId": "req-err-1"}); err != nil {
			t.Fatal(err)
		}
		reply := make(chan map[string]any, 1)
		go func() {
			msg, recvErr := transport.Recv()
			if recvErr == nil {
				reply <- msg
			}
		}()
		select {
		case msg := <-reply:
			if msg[FieldAction] != "thread" || msg[FieldStatus] != StatusError || msg[FieldCode] != "grpc_resourceexhausted" || msg[FieldMessage] != "quota exceeded" || msg["requestId"] != "req-err-1" {
				t.Fatalf("unexpected error reply: %#v", msg)
			}
		case <-time.After(time.Second):
			t.Fatal("async unary gRPC error was suppressed on unbounded context")
		}
		waitPendingCleared(t, transport, "req-err-1")
	})

	t.Run("suppresses error on timeout and cleans up pending", func(t *testing.T) {
		url, engine := newGRPCTestEngine(t, "")
		done := make(chan struct{})
		engine.setResponder(func(ctx context.Context, method string, _ map[string]any) (*sdkpb.OperationResponse, error) {
			if method == "StartThread" {
				<-ctx.Done()
				close(done)
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			return nil, nil
		})
		transport, err := newGRPCTransport(url, time.Second, 50*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		defer transport.Close()
		if err := transport.Send(map[string]any{"action": "connect", "apiKey": "test-api-key"}); err != nil {
			t.Fatal(err)
		}
		if _, err := transport.Recv(); err != nil {
			t.Fatal(err)
		}
		if err := transport.SendContext(context.Background(), map[string]any{"action": "thread", "threadKey": "order:timeout", "requestId": "req-timeout-1"}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("timed-out unary call did not expire")
		}
		waitPendingCleared(t, transport, "req-timeout-1")
		select {
		case msg := <-transport.messages:
			t.Fatalf("unexpected enqueued message after timeout: %#v", msg)
		default:
		}
	})

	t.Run("suppresses error on caller cancellation and cleans up pending", func(t *testing.T) {
		url, engine := newGRPCTestEngine(t, "")
		started := make(chan struct{})
		done := make(chan struct{})
		engine.setResponder(func(ctx context.Context, method string, _ map[string]any) (*sdkpb.OperationResponse, error) {
			if method == "StartThread" {
				close(started)
				<-ctx.Done()
				close(done)
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			return nil, nil
		})
		transport, err := newGRPCTransport(url, time.Second, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer transport.Close()
		if err := transport.Send(map[string]any{"action": "connect", "apiKey": "test-api-key"}); err != nil {
			t.Fatal(err)
		}
		if _, err := transport.Recv(); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		if err := transport.SendContext(ctx, map[string]any{"action": "thread", "threadKey": "order:cancel", "requestId": "req-cancel-1"}); err != nil {
			cancel()
			t.Fatal(err)
		}
		select {
		case <-started:
		case <-time.After(time.Second):
			cancel()
			t.Fatal("unary call did not start")
		}
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("cancelled unary call did not finish")
		}
		waitPendingCleared(t, transport, "req-cancel-1")
		select {
		case msg := <-transport.messages:
			t.Fatalf("unexpected enqueued message after cancellation: %#v", msg)
		default:
		}
	})
}
