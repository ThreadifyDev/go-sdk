package threadify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const defaultBrowserTokenTTLSeconds = 300

// BrowserGrant is a short-lived, origin-scoped capability grant for @threadify/sdk/browser.
// Its JSON tags match the `{ "token", "expires_at" }` payload expected by ThreadifyBrowser.connect.
type BrowserGrant struct {
	Token     string `json:"token"`
	ExpiresAt string `json:"expires_at"`
}

// BrowserTokenOptions configures a browser capability grant request.
type BrowserTokenOptions struct {
	Origin     string
	Actions    []string
	ThreadKeys []string
	ThreadIDs  []string
	TTLSeconds int
}

type browserTokenRequest struct {
	Origin     string   `json:"origin"`
	Actions    []string `json:"actions"`
	ThreadIDs  []string `json:"thread_ids"`
	ThreadKeys []string `json:"thread_keys"`
	TTLSeconds int      `json:"ttl_seconds"`
}

func cleanBrowserList(values []string, label string) ([]string, error) {
	if len(values) == 0 {
		return []string{}, nil
	}
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, item := range values {
		trimmed := strings.TrimSpace(item)
		if trimmed == "" {
			return nil, fmt.Errorf("%s must contain only non-empty strings", label)
		}
		if _, exists := seen[trimmed]; !exists {
			seen[trimmed] = struct{}{}
			out = append(out, trimmed)
		}
	}
	return out, nil
}

func resolveBrowserActions(actions []string, hasKeys bool) ([]string, error) {
	if actions == nil {
		if hasKeys {
			return []string{"startThread", ActionRecordThreadEvent}, nil
		}
		return []string{ActionRecordThreadEvent}, nil
	}
	cleaned, err := cleanBrowserList(actions, "actions")
	if err != nil {
		return nil, err
	}
	if len(cleaned) == 0 {
		return nil, fmt.Errorf("actions must not be empty")
	}
	return cleaned, nil
}

func buildBrowserTokenRequest(opts *BrowserTokenOptions) (browserTokenRequest, error) {
	origin := strings.TrimSpace(opts.Origin)
	if origin == "" {
		return browserTokenRequest{}, fmt.Errorf("origin is required")
	}
	ttl := opts.TTLSeconds
	if ttl == 0 {
		ttl = defaultBrowserTokenTTLSeconds
	}
	if ttl < 1 || ttl > 300 {
		return browserTokenRequest{}, fmt.Errorf("ttlSeconds must be between 1 and 300")
	}
	keys, err := cleanBrowserList(opts.ThreadKeys, "threadKeys")
	if err != nil {
		return browserTokenRequest{}, err
	}
	ids, err := cleanBrowserList(opts.ThreadIDs, "threadIDs")
	if err != nil {
		return browserTokenRequest{}, err
	}
	if len(keys) == 0 && len(ids) == 0 {
		return browserTokenRequest{}, fmt.Errorf("at least one of threadKeys or threadIDs is required")
	}
	actions, err := resolveBrowserActions(opts.Actions, len(keys) > 0)
	if err != nil {
		return browserTokenRequest{}, err
	}
	return browserTokenRequest{
		Origin:     origin,
		Actions:    actions,
		ThreadIDs:  ids,
		ThreadKeys: keys,
		TTLSeconds: ttl,
	}, nil
}

func decodeBrowserGrant(statusCode int, raw []byte) (*BrowserGrant, error) {
	if statusCode != http.StatusCreated {
		return nil, fmt.Errorf("browser token request failed (%d): %s", statusCode, strings.TrimSpace(string(raw)))
	}
	var out BrowserGrant
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode browser token response: %w", err)
	}
	if out.Token == "" || out.ExpiresAt == "" {
		return nil, fmt.Errorf("engine returned an invalid browser token response")
	}
	return &out, nil
}

func postBrowserToken(ctx context.Context, client *http.Client, timeout time.Duration, baseURL, apiKey string, opts *BrowserTokenOptions) (*BrowserGrant, error) {
	payload, err := buildBrowserTokenRequest(opts)
	if err != nil {
		return nil, err
	}
	requestCtx, cancel, err := boundedContext(ctx, timeout)
	if err != nil {
		return nil, fmt.Errorf("browser token request: %w", err)
	}
	defer cancel()

	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encode browser token request: %w", err)
	}
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, strings.TrimRight(baseURL, "/")+"/v1/browser-tokens", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("create browser token request: %w", err)
	}
	req.Header.Set("Content-Type", jsonType)
	req.Header.Set("Accept", jsonType)
	req.Header.Set(apiKeyHeader, apiKey)

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("browser token request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read browser token response: %w", err)
	}
	return decodeBrowserGrant(resp.StatusCode, raw)
}

// CreateBrowserToken statelessly mints a short-lived browser capability grant over HTTP/HTTPS
// without opening a persistent gRPC connection.
//
//nolint:gocritic // value options struct keeps caller ergonomics consistent with InviteParty/WithOptions
func CreateBrowserToken(ctx context.Context, engineURL, apiKey string, opts BrowserTokenOptions) (*BrowserGrant, error) {
	if err := requireNonEmpty("apiKey", apiKey); err != nil {
		return nil, err
	}
	gqlURL, err := engineEndpoints(engineURL)
	if err != nil {
		return nil, err
	}
	baseURL := strings.TrimSuffix(strings.TrimRight(gqlURL, "/"), "/graphql")
	return postBrowserToken(ctx, http.DefaultClient, defaultRequestTimeout, baseURL, apiKey, &opts)
}

// CreateBrowserToken mints a short-lived, origin-scoped browser capability grant
// using this connection's Engine URL and service API key.
//
//nolint:gocritic // value options struct keeps caller ergonomics consistent with InviteParty/WithOptions
func (c *Connection) CreateBrowserToken(ctx context.Context, opts BrowserTokenOptions) (*BrowserGrant, error) {
	dr, err := c.getDataRetriever()
	if err != nil {
		return nil, err
	}
	return postBrowserToken(ctx, dr.client.client, dr.client.requestTimeout, dr.client.restBaseURL(), dr.client.apiKey, &opts)
}

// CreateBrowserToken mints a short-lived, origin-scoped browser capability grant
// pre-scoped to this thread's ID.
//
//nolint:gocritic // value options struct keeps caller ergonomics consistent with InviteParty/WithOptions
func (t *ThreadInstance) CreateBrowserToken(ctx context.Context, opts BrowserTokenOptions) (*BrowserGrant, error) {
	if t == nil || t.conn == nil {
		return nil, fmt.Errorf("ThreadInstance is nil")
	}
	if err := requireNonEmpty("threadId", t.ThreadID); err != nil {
		return nil, err
	}
	ids := make([]string, 0, 1+len(opts.ThreadIDs))
	ids = append(ids, t.ThreadID)
	ids = append(ids, opts.ThreadIDs...)
	opts.ThreadIDs = ids
	return t.conn.CreateBrowserToken(ctx, opts)
}

// CreateBrowserToken statelessly mints a short-lived browser capability grant using the Factory's configuration.
//
//nolint:gocritic // value options struct keeps caller ergonomics consistent with InviteParty/WithOptions
func (f *Factory) CreateBrowserToken(ctx context.Context, opts BrowserTokenOptions) (*BrowserGrant, error) {
	timeout := f.config.RequestTimeout
	if timeout <= 0 {
		timeout = defaultRequestTimeout
	}
	if err := requireNonEmpty("apiKey", f.config.APIKey); err != nil {
		return nil, err
	}
	gqlURL, err := engineEndpoints(f.config.EngineURL)
	if err != nil {
		return nil, err
	}
	baseURL := strings.TrimSuffix(strings.TrimRight(gqlURL, "/"), "/graphql")
	return postBrowserToken(ctx, http.DefaultClient, timeout, baseURL, f.config.APIKey, &opts)
}
