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

    // Resolve the order and send one completed step when the callback exits.
    err = conn.Step("order:ORD-123", "order_received").Run(ctx, func(sc *threadify.StepContext) error {
        sc.AddContext(map[string]any{"amount": 99.99})
        return nil
    })
    if err != nil { log.Fatal(err) }
}
```

The Engine URL is required: Threadify is self-hosted, so there is no default
Engine. Use the URL from **Settings → Engine**. The SDK connects over native
HTTP/2 gRPC and derives the gRPC and GraphQL paths from the Engine URL, keeping
any reverse-proxy prefix. `Create(&Config{...})` needs `EngineURL` too.

The Engine ingress must support native HTTP/2 gRPC at
`/threadify.v1.ThreadifyService/*` under the supplied URL prefix. `https://` uses
verified TLS; an explicit `http://` URL uses cleartext HTTP/2. Connections open a
server stream (`Watch`) for notifications and triggered steps, and send commands
and acknowledgements using unary RPCs. Caller deadlines and cancellation apply to
individual RPCs. Archived reads use GraphQL at `<engineURL>/graphql`. A failed
gRPC connection never replays an operation automatically.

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
`Default` team uses unscoped ID derivation; non-default teams derive isolated
IDs per team, so two different teams using the same key get separate threads).
Choose a stable application identifier for the session, order, or process. The
Engine owns the generated `ThreadID` and key mapping, so callers do not need to
persist the ID or retain a handle across requests.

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
err = thread.Step("tool_call").Run(ctx, func(sc *threadify.StepContext) error {
    sc.AddContext(map[string]any{"tool": "search"})
    return nil
})
```

Existing threads return their stored rulebook and pinned version, label, refs, and
tags. Omitting the rulebook on resume is expected. Repeating the same rulebook is
allowed and keeps the pinned version; a conflicting rulebook returns an error.
Creation options do not overwrite existing metadata; use `AddRefs` for reference
updates and `AttachRulebook(ctx, "eu-gdpr", "Billing country is DE")` to layer an
additional published rulebook mid-flight. `ThreadInstance` exposes `ThreadKey`,
`Label`, `RulebookName`, `RulebookVersion`, `RulebookID`, `AttachedRulebooks`,
`Refs`, and `Tags` from the response.

An unknown key with no options creates a free-form thread. Initialize rulebook-bound
sessions before workers or exporters report their first steps. Closed threads
reject resolution and writes; keys stay bound to the original thread. A new
process needs a new key. Keys are trimmed, non-empty UTF-8 strings limited to
1024 bytes. Concurrent resolutions of the same key return the same Engine thread.

`Start` creates an unkeyed thread; prefer `Thread` for keyed threads.

### Minting Browser Capability Tokens

To let `@threadify/sdk/browser` connect without exposing your service API key,
mint a short-lived capability grant from your backend via `conn.CreateBrowserToken`,
`thread.CreateBrowserToken`, or stateless `threadify.CreateBrowserToken`:

```go
grant, err := conn.CreateBrowserToken(ctx, threadify.BrowserTokenOptions{
    Origin:     "https://app.example.com",
    ThreadKeys: []string{"session:SESSION-123"},
    Actions:    []string{"startThread", "recordThreadEvent", "can", "waitFor"},
    TTLSeconds: 300,
})
// Or bound to an open thread: thread.CreateBrowserToken(ctx, opts)
// Or stateless without gRPC: threadify.CreateBrowserToken(ctx, engineURL, apiKey, opts)
```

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

### 4. Run a step

Use `conn.Step(key, name)` to create or resume a thread in the final report.
Use `thread.Step(name)` on a resolved thread, or `conn.StepByID(id, name)`
when you already know its internal ID and have write access. The ID form
only writes to an existing thread. All three accept the same callback.

```go
err := conn.Step("order:ORD-123", "ship").Run(ctx, func(sc *threadify.StepContext) error {
    shipment, err := dispatch(sc, order)
    if err != nil { return err }
    if shipment.Declined {
        sc.Failed("Dispatch declined")
        return nil
    }
    sc.AddContext(map[string]any{"trackingNumber": shipment.TrackingNumber})
    sc.AddPrivateContext(map[string]any{"customerEmail": order.Email}) // vaulted as $tok:v1: before storage
    sc.Success("Order shipped")
    return nil
})
```

Use `sc.AddPrivateContext(data)` (or `sc.AddContext(data, true)`, and
`CheckpointOptions{PrivateKeys: []string{...}}` on triggered-step checkpoints)
to vault sensitive context values as stateless PQ SIV `$tok:v1:` tokens before
storage.

`StepContext` embeds `context.Context`. Pass it to existing Go functions.
The SDK starts timing on entry. It sends one report after the callback exits,
including the context fields and any sub-steps. A normal return defaults to
success. `sc.Success`, `sc.Failed` and `sc.Error` only set the local outcome and
accept a message or a `map[string]any`. A returned error or panic overrides
the outcome to `error` and propagates to the caller. The default message is
`Operation errored`. Supply safe text with `sc.Failed` or `sc.Error` to
override it. Raw errors, panic values and callback results stay local.

Use `sc.Step` for an explicitly timed child. Each child becomes one detail
on the parent, with a duration in milliseconds. Child errors return to the
callback. Returning that error also fails the parent. Children cannot have
further children. Wait for any concurrent work before returning.

```go
err := thread.Step("checkout").Run(ctx, func(sc *threadify.StepContext) error {
    return sc.Step("check_stock", func(child *threadify.StepContext) error {
        return checkStock(child, order)
    })
})
```

For a typed application result, use `RunStep` with a thread, or
`RunStepAs` with a prepared step such as `conn.Step(key, name)`.

```go
payment, err := threadify.RunStep(ctx, thread, "payment", func(sc *threadify.StepContext) (Payment, error) {
    return charge(sc, order)
})
```

Use `RunWithResult` instead of `Run` for the Engine acknowledgement.
Use `.WithOptions(threadify.ReportOptions{...})` before running to set
`WaitFor`, `Timeout`, `ServiceName`, or key-only creation defaults in
`Thread: &threadify.ThreadOptions{...}`. To check permission before work,
resolve the thread first and use `Can`. The next matching step claims that
grant on callback entry. Override the report's deduplication key with
`sc.IdempotencyKey("payment:attempt-2")` when needed.

Use `errors.As` with `*threadify.StepReportError` for reporting or validation
errors. When work and reporting both fail, their errors are joined so callers can
inspect both with `errors.Is` and `errors.As`. A panic is rethrown unchanged.
An already cancelled context prevents work from starting. Cancellation during
the callback still allows a bounded final reporting attempt. The SDK performs no
automatic retry or separate thread lookup. A rejected report does not imply that
retrying the business operation is safe.

## Run a step only when Threadify triggers it

Register the callback once on the shared connection at startup. In a rulebook,
call `ctx.triggerStep("send_receipt", { orderId })` to queue it. The SDK runs
the callback on dispatch and checkpoints `send_receipt` when it succeeds.

```go
receipt := threadify.TriggeredStep{
    Name: "send_receipt",
    Run: func(ctx *threadify.TriggeredStepContext) (any, error) {
        orderID, _ := ctx.Input["orderId"].(string)
        if orderID == "" {
            ctx.Failed("Missing order ID")
            return nil, nil
        }
        if err := emailReceipt(ctx.Context(), orderID, ctx.Run.ID); err != nil {
            return nil, err
        }
        ctx.Success("Receipt sent")
        return nil, nil
    },
}
conn, err := threadify.Connect(ctx, engineURL, apiKey,
    threadify.WithServiceName("orders"), threadify.WithSteps(receipt))
if err != nil {
    return err
}
defer conn.Close()
// Keep the service running here.
```

An error allows a retry. Use `ctx.Failed` and return `nil, nil` for a permanent rejection. Use `ctx.Step` to save additional checkpoints. See the [matching rulebook](https://docs.threadify.dev/core-concepts/jobs/triggered-steps#trigger-it-from-a-rule).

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
-   `WithMaxInFlight(int)`: Set the maximum number of unacknowledged notifications in flight (1-100, default: 10).

-   `WithSteps(...TriggeredStep)` registers triggered step callbacks.
-   `WithStepConcurrency(int)` limits simultaneous runs per connection.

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
make bump-version VERSION=0.7.0
```

This updates the repo's `VERSION` file, which is the source for `threadify.Version`.

### Publishing a Release
After updating `VERSION` and merging your changes:

```bash
git tag v0.7.0
git push origin v0.7.0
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


## Rulebook coordination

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
// Use grant.Cancel(ctx) if you decide against running the operation.
_ = grant
result, err := thread.Step("charge").WithOptions(threadify.ReportOptions{
    WaitFor: true, Timeout: 15 * time.Second,
}).RunWithResult(ctx, func(sc *threadify.StepContext) error {
    sc.AddContext(map[string]any{"amount": 42})
    return chargeOrder(sc, "ORD-1001")
})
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

For delayed events, call `sc.RecordedTimes(start, end)` inside the callback.
Use `sc.SubStep(name, data, status)` or `sc.SubStepAt(name, data, at)` to
include previously completed details in the same report.

CI runs race tests for the module. Release tags must match `VERSION` (e.g. `v0.7.0`).
