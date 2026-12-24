package threadify

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ThreadifyDev/go-sdk/internal/sdkpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

const (
	grpcService       = "threadify.v1.ThreadifyService"
	grpcMethodConnect = "Connect"
)

var grpcMethods = map[string]string{
	"connect": grpcMethodConnect, "closeConnection": "CloseConnection", "heartbeat": "Heartbeat",
	"renewBrowserToken": "RenewBrowserToken", "thread": "StartThread", "startThread": "StartThread",
	ActionRecordThreadEvent: "RecordThreadEvent", "can": "Can", "waitFor": "WaitFor", "addRefs": "AddRefs",
	ActionAttachRulebook: "AttachRulebook",
	"closeThread": "CloseThread", "threadEnd": "CloseThread", "inviteParty": "InviteParty", "joinThread": "JoinThread",
	"subscribe": "Subscribe", "unsubscribe": "Unsubscribe", "ack_notification": "AcknowledgeNotification",
	"register_jobs": "RegisterJobs", "job_heartbeat": "JobHeartbeat", "job_step_load": "JobStepLoad",
	"job_step_save": "JobStepSave", "job_complete": "JobComplete", "job_fail": "JobFail", "job_release": "JobRelease",
}

// grpcTransport adapts the SDK's internal request routing to individual typed
// protobuf RPCs. JSON is used only for conversion to generated messages, never
// as a gRPC wire format. Watch is a separate server stream; ACKs remain unary.
type grpcTransport struct {
	channel        *grpc.ClientConn
	prefix         string
	connectTimeout time.Duration
	requestTimeout time.Duration
	ctx            context.Context
	cancel         context.CancelFunc
	messages       chan map[string]any
	mu             sync.Mutex
	sessionID      string
	pending        map[string]context.CancelFunc
	terminal       error
	closeOnce      sync.Once
	channelClose   sync.Once
	channelErr     error
	closing        bool
}

func newGRPCTransport(engineURL string, connectTimeout, requestTimeout time.Duration) (*grpcTransport, error) {
	// Validate through the same path as GraphQL, including credentials,
	// malformed ports, and fragments, before creating a channel.
	if _, err := engineEndpoints(engineURL); err != nil {
		return nil, err
	}
	u, err := url.Parse(strings.TrimSpace(engineURL))
	if err != nil {
		return nil, err
	}
	port := u.Port()
	var security credentials.TransportCredentials
	if u.Scheme == schemeHTTPS {
		security = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
		if port == "" {
			port = "443"
		}
	} else {
		// Cleartext is selected only by an explicit http:// Engine URL.
		security = insecure.NewCredentials()
		if port == "" {
			port = "80"
		}
	}
	channel, err := grpc.NewClient("dns:///"+net.JoinHostPort(u.Hostname(), port),
		grpc.WithTransportCredentials(security), grpc.WithDisableRetry(),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(2*1024*1024), grpc.MaxCallSendMsgSize(2*1024*1024)))
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &grpcTransport{
		channel: channel, prefix: strings.TrimRight(u.EscapedPath(), "/"),
		connectTimeout: connectTimeout, requestTimeout: requestTimeout,
		ctx: ctx, cancel: cancel, messages: make(chan map[string]any, 256), pending: make(map[string]context.CancelFunc),
	}, nil
}

func (t *grpcTransport) path(method string) string {
	return t.prefix + "/" + grpcService + "/" + method
}

func grpcRequest(msg map[string]any) (string, *dynamicpb.Message, error) {
	method := grpcMethods[asString(msg[FieldAction])]
	if method == "" {
		return "", nil, fmt.Errorf("unsupported gRPC operation %q", msg[FieldAction])
	}
	service := (&sdkpb.OperationResponse{}).ProtoReflect().Descriptor().ParentFile().Services().ByName("ThreadifyService")
	descriptor := service.Methods().ByName(protoreflect.Name(method))
	request := dynamicpb.NewMessage(descriptor.Input())
	fields := make(map[string]any, len(msg))
	for key, value := range msg {
		if key != FieldAction {
			if method == "AcknowledgeNotification" && key == "ackToken" {
				key = "ack_token"
			}
			fields[key] = value
		}
	}
	raw, err := json.Marshal(fields)
	if err == nil {
		err = protojson.Unmarshal(raw, request)
	}
	if err != nil {
		return "", nil, fmt.Errorf("encode %s: %w", method, err)
	}
	return method, request, nil
}

func grpcResponse(response *sdkpb.OperationResponse, action, requestID string) map[string]any {
	result := response.GetData().AsMap()
	if result == nil {
		result = map[string]any{}
	}
	if _, ok := result[FieldAction]; !ok {
		result[FieldAction] = action
	}
	if response.Status != "" {
		result[FieldStatus] = response.Status
	}
	if response.Code != "" {
		result[FieldCode] = response.Code
	}
	if response.Message != "" {
		result[FieldMessage] = response.Message
	}
	if response.SessionId != "" {
		result["sessionId"] = response.SessionId
	}
	if requestID != "" {
		result["requestId"] = requestID
	} else {
		// The Engine may assign an internal ID to a unary operation. Legacy SDK
		// calls wait by action and must not see an unknown correlation ID.
		delete(result, "requestId")
	}
	return result
}

func (t *grpcTransport) Send(msg map[string]any) error {
	return t.SendContext(context.Background(), msg)
}

func (t *grpcTransport) SendContext(ctx context.Context, msg map[string]any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if t.ctx.Err() != nil {
		return t.failure()
	}
	action, id := asString(msg[FieldAction]), asString(msg["requestId"])
	method, request, err := grpcRequest(msg)
	if err != nil {
		return err
	}
	callCtx, cleanup, err := t.prepareUnaryCall(ctx, method, id)
	if err != nil {
		return err
	}
	invoke := func() error {
		return t.invokeUnary(callCtx, method, action, id, request)
	}
	// Correlated requests complete asynchronously so the connection can keep
	// reading notifications and multiple waits concurrently. Legacy calls without
	// IDs complete before Send returns, preserving their context lifetime.
	if id != "" && method != grpcMethodConnect {
		t.runAsyncUnary(callCtx, action, id, invoke, cleanup)
		return nil
	}
	defer cleanup()
	return invoke()
}

func (t *grpcTransport) prepareUnaryCall(ctx context.Context, method, id string) (callCtx context.Context, cleanup func(), err error) {
	sessionID := t.currentSessionID()
	if method != grpcMethodConnect && sessionID == "" {
		return nil, nil, errors.New("gRPC session is not connected")
	}
	reqCtx, timeoutCancel := t.withCallTimeout(ctx, method)
	callCtx, cancel := context.WithCancel(reqCtx)
	stop := context.AfterFunc(t.ctx, cancel)
	if sessionID != "" {
		callCtx = metadata.AppendToOutgoingContext(callCtx, "x-threadify-session", sessionID)
	}
	if err := t.registerPending(id, cancel); err != nil {
		stop()
		cancel()
		timeoutCancel()
		return nil, nil, err
	}
	cleanup = func() {
		defer timeoutCancel()
		defer stop()
		defer cancel()
		if id != "" {
			t.unregisterPending(id)
		}
	}
	return callCtx, cleanup, nil
}

func (t *grpcTransport) runAsyncUnary(callCtx context.Context, action, id string, invoke func() error, cleanup func()) {
	go func() {
		defer cleanup()
		if err := invoke(); err != nil && callCtx.Err() == nil && t.ctx.Err() == nil {
			s := status.Convert(err)
			t.enqueue(map[string]any{FieldAction: action, FieldStatus: StatusError, FieldCode: "grpc_" + strings.ToLower(s.Code().String()), FieldMessage: s.Message(), "requestId": id})
		}
	}()
}

func (t *grpcTransport) withCallTimeout(ctx context.Context, method string) (context.Context, context.CancelFunc) {
	if _, bounded := ctx.Deadline(); bounded {
		return ctx, func() {}
	}
	timeout := t.requestTimeout
	if method == grpcMethodConnect {
		timeout = t.connectTimeout
	}
	return context.WithTimeout(ctx, timeout)
}

func (t *grpcTransport) currentSessionID() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.sessionID
}

func (t *grpcTransport) registerPending(id string, cancel context.CancelFunc) error {
	if id == "" {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, exists := t.pending[id]; exists {
		return fmt.Errorf("duplicate gRPC request ID")
	}
	t.pending[id] = cancel
	return nil
}

func (t *grpcTransport) unregisterPending(id string) {
	t.mu.Lock()
	delete(t.pending, id)
	t.mu.Unlock()
}

func (t *grpcTransport) invokeUnary(callCtx context.Context, method, action, id string, request *dynamicpb.Message) error {
	response := &sdkpb.OperationResponse{}
	if err := t.channel.Invoke(callCtx, t.path(method), request, response); err != nil {
		return err
	}
	result := grpcResponse(response, action, id)
	if method == grpcMethodConnect && asString(result[FieldStatus]) == StatusSuccess {
		return t.completeConnect(callCtx, result)
	}
	t.enqueue(result)
	return nil
}

func (t *grpcTransport) completeConnect(callCtx context.Context, result map[string]any) error {
	newSession := asString(result["sessionId"])
	if newSession == "" {
		return errors.New("engine returned no gRPC session ID")
	}
	t.mu.Lock()
	t.sessionID = newSession
	t.mu.Unlock()
	stream, err := t.openWatch(callCtx)
	if err != nil {
		return fmt.Errorf("open gRPC delivery stream: %w", err)
	}
	t.enqueue(result)
	go t.watch(stream)
	return nil
}

func (t *grpcTransport) openWatch(connectCtx context.Context) (grpc.ClientStream, error) {
	t.mu.Lock()
	sessionID := t.sessionID
	t.mu.Unlock()
	ctx := metadata.AppendToOutgoingContext(t.ctx, "x-threadify-session", sessionID)
	stream, err := t.channel.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, t.path("Watch"))
	if err != nil {
		return nil, err
	}
	if err := stream.SendMsg(&sdkpb.EmptyRequest{}); err != nil {
		return nil, err
	}
	if err := stream.CloseSend(); err != nil {
		return nil, err
	}
	// Watch lives for the connection, but establishment must respect Connect's
	// deadline. The Engine flushes initial headers after attaching this session.
	ready := make(chan error, 1)
	go func() {
		response := &sdkpb.OperationResponse{}
		err := stream.RecvMsg(response)
		if err == nil {
			message := grpcResponse(response, "", "")
			if asString(message[FieldAction]) != "ready" || asString(message[FieldStatus]) != StatusSuccess {
				err = errors.New("engine did not acknowledge the gRPC delivery stream")
			}
		}
		ready <- err
	}()
	select {
	case err := <-ready:
		return stream, err
	case <-connectCtx.Done():
		t.fail(connectCtx.Err())
		return nil, connectCtx.Err()
	case <-t.ctx.Done():
		return nil, t.failure()
	}
}

func (t *grpcTransport) watch(stream grpc.ClientStream) {
	for {
		response := &sdkpb.OperationResponse{}
		if err := stream.RecvMsg(response); err != nil {
			t.mu.Lock()
			closing := t.closing
			t.mu.Unlock()
			if t.ctx.Err() == nil && !closing {
				t.fail(fmt.Errorf("gRPC delivery stream ended; reconnect explicitly: %w", err))
			}
			return
		}
		message := grpcResponse(response, "", "")
		if asString(message[FieldAction]) != "ready" {
			t.enqueue(message)
		}
	}
}

// CancelRequest cancels a single unary call; it never tears down unrelated
// requests or the Watch stream.
func (t *grpcTransport) CancelRequest(id string) {
	t.mu.Lock()
	cancel := t.pending[id]
	t.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (t *grpcTransport) enqueue(message map[string]any) {
	select {
	case t.messages <- message:
	case <-t.ctx.Done():
	default:
		t.fail(errors.New("gRPC receive buffer is full; connection closed without dropping deliveries silently"))
	}
}

func (t *grpcTransport) fail(err error) {
	t.mu.Lock()
	if t.terminal == nil {
		t.terminal = err
	}
	t.mu.Unlock()
	t.cancel()
	_ = t.closeChannel()
}

func (t *grpcTransport) failure() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.terminal != nil {
		return t.terminal
	}
	return io.EOF
}

func (t *grpcTransport) Recv() (map[string]any, error) {
	select {
	case msg := <-t.messages:
		return msg, nil
	default:
	}
	select {
	case msg := <-t.messages:
		return msg, nil
	case <-t.ctx.Done():
		return nil, t.failure()
	}
}

func (t *grpcTransport) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return t.CloseContext(ctx)
}

func (t *grpcTransport) closeChannel() error {
	t.channelClose.Do(func() { t.channelErr = t.channel.Close() })
	return t.channelErr
}

func (t *grpcTransport) CloseContext(ctx context.Context) error {
	t.closeOnce.Do(func() {
		t.mu.Lock()
		sessionID := t.sessionID
		t.closing = true
		t.mu.Unlock()
		if sessionID != "" && t.ctx.Err() == nil && ctx.Err() == nil {
			closeCtx, cancel := context.WithTimeout(ctx, time.Second)
			closeCtx = metadata.AppendToOutgoingContext(closeCtx, "x-threadify-session", sessionID)
			// Explicitly release server resources; Watch cancellation remains the
			// fallback if this best-effort close cannot reach the Engine.
			_ = t.channel.Invoke(closeCtx, t.path("CloseConnection"), &sdkpb.EmptyRequest{}, &sdkpb.OperationResponse{})
			cancel()
		}
		t.cancel()
		_ = t.closeChannel()
	})
	return t.closeChannel()
}
