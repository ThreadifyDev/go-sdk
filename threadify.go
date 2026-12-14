package threadify

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

type Option func(*ConnectOptions)

func WithServiceName(name string) Option {
	return func(o *ConnectOptions) {
		o.ServiceName = name
	}
}

func WithDebug(debug bool) Option {
	return func(o *ConnectOptions) {
		o.Debug = debug
		if debug && o.Logger == nil {
			o.Logger = slog.Default()
		}
	}
}

func WithLogger(logger Logger) Option {
	return func(o *ConnectOptions) {
		o.Logger = logger
	}
}

func WithMaxInFlight(n int) Option {
	return func(o *ConnectOptions) {
		o.MaxInFlight = n
	}
}

func WithConnectTimeout(d time.Duration) Option {
	return func(o *ConnectOptions) {
		o.ConnectTimeout = d
	}
}

// WithRequestTimeout sets the maximum duration for ordinary SDK requests.
// A shorter deadline on the caller's context still takes precedence.
func WithRequestTimeout(d time.Duration) Option {
	return func(o *ConnectOptions) {
		o.RequestTimeout = d
	}
}

func WithDialer(d Dialer) Option {
	return func(o *ConnectOptions) {
		o.Dialer = d
	}
}

// WithTransport chooses "grpc" or "websocket" (the compatibility default).
// The gRPC transport requires HTTP/2 support and session affinity at the Engine
// ingress. A failed gRPC connection never falls back to WebSocket.
func WithTransport(name string) Option {
	return func(o *ConnectOptions) { o.Transport = name }
}

// WithGRPC selects native gRPC for commands and notification delivery.
func WithGRPC() Option { return WithTransport(transportGRPC) }

// WithSteps registers trigger-only steps on the connection.
func WithSteps(steps ...StepDefinition) Option {
	return func(o *ConnectOptions) {
		o.Steps = append(o.Steps, steps...)
	}
}

// WithStepConcurrency sets the maximum number of triggered step runs executed
// concurrently by this connection (1-100, default 10).
func WithStepConcurrency(n int) Option {
	return func(o *ConnectOptions) {
		o.StepConcurrency = n
	}
}

// Connect opens a connection to your Threadify Engine. engineURL is the
// Engine's base URL, such as https://threadify.example.com; the SDK derives
// its WebSocket and GraphQL paths, keeping any reverse-proxy prefix.
func Connect(ctx context.Context, engineURL, apiKey string, opts ...Option) (*Connection, error) {
	if err := validateContext(ctx); err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	if err := requireNonEmpty("apiKey", apiKey); err != nil {
		return nil, err
	}

	o, err := resolveConnectOptions(engineURL, opts)
	if err != nil {
		return nil, err
	}

	dialCtx, cancel := context.WithTimeout(ctx, o.ConnectTimeout)
	defer cancel()

	transport, err := dialTransport(dialCtx, engineURL, &o)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}

	if err := sendConnectHandshake(dialCtx, transport, apiKey, &o); err != nil {
		_ = transport.Close()
		return nil, err
	}

	conn := newConnection(transport, apiKey, o.ServiceName, &o)
	if len(o.Steps) > 0 {
		if _, regErr := conn.jobRunner.register(dialCtx, o.Steps, o.StepConcurrency); regErr != nil {
			_ = conn.closeNow()
			return nil, regErr
		}
	}
	return conn, nil
}

func dialTransport(dialCtx context.Context, engineURL string, o *ConnectOptions) (Transport, error) {
	if o.Transport == transportGRPC {
		return newGRPCTransport(engineURL, o.ConnectTimeout, o.RequestTimeout)
	}
	return o.Dialer.Dial(dialCtx, o.wsURL)
}

func sendConnectHandshake(dialCtx context.Context, transport Transport, apiKey string, o *ConnectOptions) error {
	connectMsg := map[string]any{
		FieldAction:      ActionConnect,
		FieldAPIKey:      apiKey,
		FieldService:     o.ServiceName,
		FieldMaxInFlight: o.MaxInFlight,
	}

	var err error
	if sender, ok := transport.(interface {
		SendContext(context.Context, map[string]any) error
	}); ok {
		err = sender.SendContext(dialCtx, connectMsg)
	} else {
		err = transport.Send(connectMsg)
	}
	if err != nil {
		return fmt.Errorf("send connect: %w", err)
	}

	type result struct {
		msg map[string]any
		err error
	}

	ch := make(chan result, 1)
	go func() {
		msg, recvErr := transport.Recv()
		ch <- result{msg, recvErr}
	}()

	select {
	case <-dialCtx.Done():
		return fmt.Errorf("connection timeout")
	case r := <-ch:
		if r.err != nil {
			return fmt.Errorf("recv connect response: %w", r.err)
		}

		action, _ := r.msg[FieldAction].(string)
		status, _ := r.msg[FieldStatus].(string)

		if action != ActionConnect || status != StatusSuccess {
			msg, _ := r.msg[FieldMessage].(string)
			if msg == "" {
				msg = "connection failed"
			}
			return fmt.Errorf("%s", msg)
		}
		return nil
	}
}

func Create(config *Config) *Factory {
	return &Factory{config: *config}
}

// Config holds static configuration for the Connection Factory.
type Config struct {
	EngineURL       string // required: your Engine's base URL, e.g. https://threadify.example.com
	APIKey          string
	ServiceName     string
	Debug           bool
	RequestTimeout  time.Duration
	Transport       string
	Steps           []StepDefinition
	StepConcurrency int
}

// Factory creates connections based on a static configuration.
type Factory struct {
	config Config
}

func (f *Factory) Connect(ctx context.Context) (*Connection, error) {
	return Connect(ctx, f.config.EngineURL, f.config.APIKey, f.connectOptions()...)
}

func (f *Factory) connectOptions() []Option {
	opts := []Option{
		WithDebug(f.config.Debug),
	}
	if f.config.Transport != "" {
		opts = append(opts, WithTransport(f.config.Transport))
	}
	if f.config.ServiceName != "" {
		opts = append(opts, WithServiceName(f.config.ServiceName))
	}
	if f.config.RequestTimeout != 0 {
		opts = append(opts, WithRequestTimeout(f.config.RequestTimeout))
	}
	if len(f.config.Steps) > 0 {
		opts = append(opts, WithSteps(f.config.Steps...))
	}
	if f.config.StepConcurrency != 0 {
		opts = append(opts, WithStepConcurrency(f.config.StepConcurrency))
	}
	return opts
}

func resolveConnectOptions(engineURL string, opts []Option) (ConnectOptions, error) {
	o := ConnectOptions{}
	for _, opt := range opts {
		opt(&o)
	}

	ws, gql, err := engineEndpoints(engineURL)
	if err != nil {
		return ConnectOptions{}, err
	}
	o.wsURL, o.graphqlURL = ws, gql
	o = o.withDefaults()
	if err := o.validate(); err != nil {
		return ConnectOptions{}, err
	}

	return o, nil
}
