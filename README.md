# Threadify Go SDK

The official Go SDK for connecting to the Threadify Engine.

## Installation

```bash
go get github.com/ThreadifyDev/go-sdk
```

## Quick Start

### 1. Connect to the Engine

Use `threadify.Connect` to establish a connection. You can configure the connection using Functional Options.

```go
package main

import (
    "context"
    "log"

    threadify "github.com/ThreadifyDev/go-sdk"
)

func main() {
    ctx := context.Background()
    conn, err := threadify.Connect(ctx, "https://threadify.example.com", "your-api-key")
    if err != nil { log.Fatal(err) }
    defer conn.Close()

    // Use the application's order ID, stable across requests and workers.
    thread, err := conn.Thread(ctx, "order:ORD-123", threadify.ThreadOptions{
        Label: "Order processing",
        Rulebook: "order_flow",
        Refs: map[string]string{"customerId": "CUSTOMER-42"},
    })
    if err != nil { log.Fatal(err) }

    _, err = thread.Step("payment_processed").
        AddContext(map[string]any{"amount": 99.99}).
        Success(ctx)
    if err != nil { log.Fatal(err) }
}
```

The Engine URL is required: Threadify is self-hosted, so there is no default
Engine. Use the URL from **Settings → Engine**. The SDK derives the WebSocket and
GraphQL paths from it, keeping any reverse-proxy prefix. `Create(&Config{...})`
needs `EngineURL` too.

To use native gRPC, select it explicitly:

```go
conn, err := threadify.Connect(ctx, "https://threadify.example.com", apiKey,
    threadify.WithGRPC(),
)
```

`WithTransport("grpc")` and `Config{Transport: "grpc"}` select the same transport.
WebSocket remains the default during migration. A failed gRPC connection never
falls back or replays an operation automatically. Thread, step, permission and
wait methods keep their existing API; archived reads still use GraphQL.

The Engine ingress must support native HTTP/2 gRPC at
`/threadify.v1.ThreadifyService/*` under the supplied URL prefix. `https://` uses
verified TLS; an explicit `http://` URL uses cleartext HTTP/2. Native connections
open a server stream for notifications, and acknowledge them using unary calls.
Caller deadlines and cancellation apply to individual RPCs.

Sessions belong to the Engine that accepted `Connect`. Use a URL pinned to one
Engine instance, or ingress routing that preserves that session's mapping using
`x-threadify-session`; ordinary round-robin request routing is unsupported.
If the session or delivery stream fails, reconnect explicitly and inspect any
uncertain operation before retrying it.

Generated protobuf messages are included in SDK releases. Maintainers can run
`make proto` or `make check-proto` with `protoc-gen-go v1.36.12` and the canonical
`proto/threadify/v1/sdk.proto` from the Engine checkout. For a separate checkout,
pass its schema path to `bash scripts/generate-proto.sh [--check] /path/to/sdk.proto`.

Ordinary SDK requests have a 1-second timeout by default, so callers can use
`context.Background()` without creating a deadline for every operation. Caller
cancellation and shorter deadlines still take precedence. Configure the SDK
default when connecting if needed:

```go
conn, err := threadify.Connect(ctx, "https://threadify.example.com", "your-api-key",
    threadify.WithRequestTimeout(15*time.Second),
)
```

### 2. Create or Resume by Thread Key

`Thread(ctx, threadKey, options...)` atomically creates or resumes a thread within
the authenticated company and caller's team. Keys are scoped **per team** (the
`Default` team keeps the legacy unscoped derivation; non-default teams derive
isolated IDs per team, so two different teams using the same key get separate
threads). Choose a stable application identifier for the session, order, or
process. The Engine owns the generated `ThreadID` and key mapping, so callers do
not need to persist the ID or retain a handle across requests.

```go
// Initialization: options supply creation defaults.
thread, err := conn.Thread(ctx, "session:SESSION-123", threadify.ThreadOptions{
    Label: "Agent session",
    Rulebook: "agent_rulebook",
    Refs: map[string]string{"customerId": "CUSTOMER-42"},
    Tags: []string{"agent"},
})
if err != nil { log.Fatal(err) }

// A later request or worker only needs the key.
thread, err = conn.Thread(ctx, "session:SESSION-123")
if err != nil { log.Fatal(err) }
_, err = thread.Step("tool_call").AddContext(map[string]any{"tool": "search"}).Success(ctx)
```

Existing threads return their stored rulebook and pinned version, label, refs, and
tags. Omitting the rulebook on resume is expected. Repeating the same rulebook is
allowed and keeps the pinned version; a conflicting rulebook returns an error.
Creation options do not overwrite existing metadata; use `AddRefs` for reference
updates. `ThreadInstance` exposes `ThreadKey`, `Label`, `RulebookName`,
`RulebookVersion`, `RulebookID`, `Refs`, and `Tags` from the response.

An unknown key with no options creates a free-form thread. Initialize rulebook-bound
sessions before workers or exporters report their first steps. Closed threads
reject resolution and writes; keys stay bound to the original thread. A new
process needs a new key. Keys are trimmed, non-empty UTF-8 strings limited to
1024 bytes. Concurrent resolutions of the same key return the same Engine thread.

`Start` remains deprecated for compatibility. New integrations should use `Thread`.

### 3. Join an Existing Thread

Use an **invitation token** (standard across teams and external parties) or join
directly by `threadId` (**same team only**).

```go
// 1. Standard (cross-team & external parties): invite and join by token
// Or generate a token from Dashboard → "Invite a team / party".
invite, err := ownerThread.InviteParty(ctx, threadify.InviteOptions{
    Role:        "logistics",
    AccessLevel: threadify.ForParticipant, // or ForExternal (default), ForObserver
    ExpiresIn:   "24h",
})
if err != nil {
    log.Fatal(err)
}

// Redeeming the token grants the encoded role/access and adds the joining team to the thread.
thread, err := otherConn.Join(ctx,
    threadify.WithJoinToken(invite.Token),
)
if err != nil {
    log.Fatal(err)
}

// 2. Same team only: direct join by threadId
// Returns a *RequestError with Code == threadify.ErrCodeInviteRequired ("invite_required") across teams.
sameTeamThread, err := conn.Join(ctx,
    threadify.WithJoinThreadID("thread-123"),
    threadify.WithJoinRole("logistics"),
)
if err != nil {
    log.Fatal(err)
}
```

### 4. Record Steps

Record steps in a thread's lifecycle. Add thread refs on the thread, and keep step data on the step.

```go
err := thread.AddRefs(ctx, map[string]string{
    "orderId": "ORD-999",
})
if err != nil {
    log.Fatal(err)
}

step := thread.Step("order_shipped")

_, err = step.
    AddContext(map[string]any{
        "trackingNumber": "TRK123456",
        "carrier":        "FedEx",
    }).
    Success(ctx, "Order has been shipped successfully")

if err != nil {
    log.Fatal(err)
}
```

## Event Subscriptions

Listen for real-time events from the engine.

```go
// Subscribe to 'step.success' events for the 'order_placed' step
err := conn.Subscribe(ctx, "step.success", "order_placed", func(n *threadify.Notification) {
    log.Printf("Order placed: %s", n.ThreadID)
    
    // Acknowledge receipt
    n.Ack()
})

// Unsubscribe when done
defer conn.Unsubscribe(ctx, "step.success", "order_placed")
```

### Event Patterns

| Pattern | Description |
| :--- | :--- |
| `step.success` | Step completed successfully |
| `step.failed` | Step failed |
| `step.*` | Any step execution event |
| `rule.violated` | Validation rule violated |
| `rule.passed` | Validation rule passed |
| `*` | All events |

## Functional Options

The SDK uses the Functional Option pattern for configuration.

### Connection Options

`Connect(ctx, engineURL, apiKey, opts...)` takes the Engine URL (one HTTP(S) base,
including any proxy prefix) and API key, then these options:

-   `WithServiceName(string)`: Set the service name (default: "default").
-   `WithDebug(bool)`: Enable debug logging.
-   `WithConnectTimeout(time.Duration)`: Set the connection timeout.
-   `WithMaxInFlight(int)`: Set the maximum number of concurrent requests.

### Thread Options

`ThreadOptions` contains optional creation defaults:

- `Label string`: Display label; never used as identity.
- `Rulebook string`: Rulebook name, resolved and pinned at creation.
- `Refs map[string]string`: Initial searchable references.
- `Tags []string`: Initial tags.
- `ServiceName string`: Override the connection service.
- `Role string`: Role used when creating a rulebook thread.

Omit the entire options value when resuming with an existing key.

### Join Options

-   `WithJoinToken(string)`: Join using a signed invitation token (standard across teams and external parties).
-   `WithJoinThreadID(string)`: Join directly by Thread ID (same team only; returns `*RequestError` with `Code == threadify.ErrCodeInviteRequired` across teams).
-   `WithJoinRole(string)`: Set the role when joining by ID.

## Versioning & Releases

This SDK follows [Semantic Versioning](https://semver.org/). Releases are published from Git tags via GitHub Actions.

### Bumping a Version
Update the SDK version locally with:

```bash
make bump-version VERSION=0.3.0
```

This updates the repo's `VERSION` file, which is the source for `threadify.Version`.

### Publishing a Release
After updating `VERSION` and merging your changes:

```bash
git tag v0.3.0
git push origin v0.3.0
```

Pushing a `v*` tag triggers the release workflow, which:
- runs the SDK test suite
- creates a GitHub Release for that tag

### Manual Version Access
The current version of the SDK is available via the `threadify.Version` value, which is sourced from the repo's `VERSION` file.

```go
fmt.Println("Threadify Go SDK Version:", threadify.Version)
```

## OpenTelemetry Integration

OpenTelemetry ingestion is handled by the standalone [`threadify-otel`](https://docs.threadify.dev/opentelemetry) collector binary (`threadify otel install`). Set `threadify.step_name` and optional `threadify.thread_key` attributes on spans using the standard OpenTelemetry SDK and point your OTLP exporter at `threadify-otel`.

## Testing

To run the SDK tests, execute:

```bash
make test
```

Alternatively, use the Go command:

```bash
go test -v ./...
```


## Rulebook coordination (0.4)

```go
conn, err := threadify.Connect(ctx, "https://threadify.example.com", apiKey,
    threadify.WithServiceName("payments"))
if err != nil { return err }
defer conn.Close()
threads, err := conn.GetThreadsByRef(ctx, map[string]string{"order_id": "ORD-1001"},
    threadify.RefQuery{Status: "active", Limit: 25})
if err != nil { return err }
if len(threads) == 0 { return fmt.Errorf("order thread not found") }
thread, err := conn.Join(ctx, threadify.WithJoinThreadID(threads[0].ID), threadify.WithJoinRole("processor"))
if err != nil { return err }
// Looking forward: may this step run next? Runs the rulebook's `before` rules
// with the data the step will carry, and reserves the step for this caller.
grant, err := thread.Can(ctx, "charge", &threadify.CanOptions{
    Context: map[string]any{"amount": 42}, Timeout: 15 * time.Second})
if err != nil { return err }
// Execute the permitted business operation here, or grant.Cancel(ctx) to release it.
_ = grant
result, err := thread.Step("charge").AddContext(map[string]any{"amount": 42}).Success(
    ctx, "charged", threadify.ReportOptions{WaitFor: true, Timeout: 15 * time.Second})
if err != nil { return err }

// Looking back: wait until a step has happened and been judged correct (it
// succeeded and every rule on it passed), from this service or another.
if _, err := thread.WaitFor(ctx, "funds_settled", &threadify.WaitForOptions{Timeout: 30 * time.Second}); err != nil { return err }
// Or wait on one exact event, e.g. after a report wait timed out.
_, err = thread.WaitFor(ctx, "charge", &threadify.WaitForOptions{StepID: result.StepID})
```

`Can` returns `THREADIFY_PERMISSION_DENIED` when a rule says no. While a
reservation is open, another caller's `Can` for the same step waits.
`WaitFor` returns `THREADIFY_VALIDATION_VIOLATED`, `THREADIFY_STEP_FAILED` or
`THREADIFY_VALIDATION_UNAVAILABLE` when the step isn't correct. The
notification helper is `WaitForNotification`.
The grant's invocation ID and default idempotency key accompany the next report
of that step. Synchronous reports return the acknowledged `StepID` and the exact
validation result. Violations, unavailable validation, duplicate synchronous
reports, and mismatched responses return errors.

Waits send one correlated request and receive one final response. Cancellation
and deadlines cancel the server wait; `errors.Is(err, context.Canceled)` and
`errors.Is(err, context.DeadlineExceeded)` remain usable. Inspect `*RequestError`
for `Code`, `RequestID`, `InvocationID`, `StepID`, and `IdempotencyKey` when supplied.
A timeout does not prove an accepted event was rolled back; query or resume
validation before retrying. Writes are not automatically retried. Default wait
time is 10 seconds, maximum 5 minutes, bounded by the caller's context. Ordinary
requests continue to use `WithRequestTimeout`.

`ThreadStep.RecordedTimes(start, end)` also supports delayed direct events.

CI runs race tests for the module. Release tags must match `VERSION` (e.g. `v0.4.0`).
