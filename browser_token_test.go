package threadify

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestCreateBrowserToken(t *testing.T) {
	var received []browserTokenRequest
	var apiKeys []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/browser-tokens" {
			http.NotFound(w, r)
			return
		}
		apiKeys = append(apiKeys, r.Header.Get("X-API-Key"))
		var body browserTokenRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		received = append(received, body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]string{ //nolint:gosec // false positive: test fixture token
			"token":      "tfb_go_grant",
			"expires_at": "2099-01-01T00:05:00Z",
		})
	}))
	defer srv.Close()

	ctx := context.Background()

	// 1. Stateless helper (defaults to startThread + recordThreadEvent and 300s TTL for threadKeys).
	grant, err := CreateBrowserToken(ctx, srv.URL, "sk_go_1", BrowserTokenOptions{
		Origin:     "https://app.example.com",
		ThreadKeys: []string{"order:1", "order:1"},
	})
	if err != nil {
		t.Fatalf("CreateBrowserToken: %v", err)
	}
	if grant.Token != "tfb_go_grant" || grant.ExpiresAt != "2099-01-01T00:05:00Z" {
		t.Fatalf("unexpected grant: %+v", grant)
	}
	rawJSON, err := json.Marshal(grant)
	if err != nil {
		t.Fatalf("marshal grant: %v", err)
	}
	if string(rawJSON) != `{"token":"tfb_go_grant","expires_at":"2099-01-01T00:05:00Z"}` {
		t.Fatalf("unexpected JSON serialization: %s", rawJSON)
	}

	// 2. Connection & ThreadInstance helpers.
	conn := &Connection{ //nolint:gosec // false positive: test fixture API key
		apiKey:         "sk_conn_2",
		graphqlURL:     srv.URL + "/graphql",
		requestTimeout: 5 * time.Second,
	}
	thread := &ThreadInstance{
		conn:     conn,
		ThreadID: "thread-uuid-1",
	}
	threadGrant, err := thread.CreateBrowserToken(ctx, BrowserTokenOptions{
		Origin:     "https://app.example.com",
		TTLSeconds: 120,
	})
	if err != nil {
		t.Fatalf("thread.CreateBrowserToken: %v", err)
	}
	if threadGrant.Token != "tfb_go_grant" {
		t.Fatalf("unexpected thread grant: %+v", threadGrant)
	}

	if len(received) != 2 {
		t.Fatalf("expected 2 requests, got %d", len(received))
	}
	if apiKeys[0] != "sk_go_1" || apiKeys[1] != "sk_conn_2" {
		t.Fatalf("unexpected API keys: %v", apiKeys)
	}
	if len(received[0].ThreadKeys) != 1 || received[0].ThreadKeys[0] != "order:1" || received[0].TTLSeconds != 300 {
		t.Fatalf("unexpected first payload: %+v", received[0])
	}
	if len(received[0].Actions) != 2 || received[0].Actions[0] != "startThread" || received[0].Actions[1] != "recordThreadEvent" {
		t.Fatalf("unexpected default keyed actions: %+v", received[0].Actions)
	}
	if len(received[1].ThreadIDs) != 1 || received[1].ThreadIDs[0] != "thread-uuid-1" || received[1].TTLSeconds != 120 {
		t.Fatalf("unexpected thread payload: %+v", received[1])
	}
	if len(received[1].Actions) != 1 || received[1].Actions[0] != "recordThreadEvent" {
		t.Fatalf("unexpected default threadId actions: %+v", received[1].Actions)
	}
}

func TestCreateBrowserTokenValidation(t *testing.T) {
	ctx := context.Background()
	if _, err := CreateBrowserToken(ctx, "https://engine.example.com", "sk_1", BrowserTokenOptions{}); err == nil {
		t.Fatal("expected error for missing origin")
	}
	if _, err := CreateBrowserToken(ctx, "https://engine.example.com", "sk_1", BrowserTokenOptions{Origin: "https://app.example.com"}); err == nil {
		t.Fatal("expected error for missing threadKeys/threadIDs")
	}
	if _, err := CreateBrowserToken(ctx, "https://engine.example.com", "sk_1", BrowserTokenOptions{
		Origin:     "https://app.example.com",
		ThreadKeys: []string{"order:1"},
		TTLSeconds: 999,
	}); err == nil {
		t.Fatal("expected error for out-of-range ttlSeconds")
	}
}
