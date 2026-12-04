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

	transport, err := o.Dialer.Dial(dialCtx, o.wsURL)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}

	connectMsg := map[string]any{
		FieldAction:      ActionConnect,
		FieldAPIKey:      apiKey,
		FieldService:     o.ServiceName,
		FieldMaxInFlight: o.MaxInFlight,
	}

	if err := transport.Send(connectMsg); err != nil {
		_ = transport.Close()
		return nil, fmt.Errorf("send connect: %w", err)
	}

	type result struct {
		msg map[string]any
		err error
	}

	ch := make(chan result, 1)
	go func() {
		msg, err := transport.Recv()
		ch <- result{msg, err}
	}()

	select {
	case <-dialCtx.Done():
		_ = transport.Close()
		return nil, fmt.Errorf("connection timeout")
	case r := <-ch:
		if r.err != nil {
			_ = transport.Close()
			return nil, fmt.Errorf("recv connect response: %w", r.err)
		}

		action, _ := r.msg[FieldAction].(string)
		status, _ := r.msg[FieldStatus].(string)

		if action != ActionConnect || status != StatusSuccess {
			_ = transport.Close()
			msg, _ := r.msg[FieldMessage].(string)
			if msg == "" {
				msg = "connection failed"
			}
			return nil, fmt.Errorf("%s", msg)
		}

		conn := newConnection(transport, apiKey, o.ServiceName, &o)
		return conn, nil
	}
}

func Create(config *Config) *Factory {
	return &Factory{config: *config}
}

// Config holds static configuration for the Connection Factory.
type Config struct {
	EngineURL      string // required: your Engine's base URL, e.g. https://threadify.example.com
	APIKey         string
	ServiceName    string
	Debug          bool
	RequestTimeout time.Duration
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
	if f.config.ServiceName != "" {
		opts = append(opts, WithServiceName(f.config.ServiceName))
	}
	if f.config.RequestTimeout != 0 {
		opts = append(opts, WithRequestTimeout(f.config.RequestTimeout))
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
