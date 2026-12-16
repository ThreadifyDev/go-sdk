package threadify

import "context"

type transport interface {
	Send(msg map[string]any) error
	Recv() (map[string]any, error)
	Close() error
}

type dialFunc func(ctx context.Context, engineURL string) (transport, error)
