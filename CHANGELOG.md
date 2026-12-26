# Changelog

## [0.11.0](https://github.com/ThreadifyDev/go-sdk/compare/v0.10.0...v0.11.0) (2026-12-26)

### Added

* Added mid-flight `ThreadInstance.AttachRulebook(ctx, rulebook, opts)` and `AttachedRulebooks` (with regenerated gRPC `AttachRulebook` bindings) so active threads can attach additional published rulebooks dynamically.
* Added `CreateBrowserToken` helpers (`Connection.CreateBrowserToken`, `ThreadInstance.CreateBrowserToken`, and stateless `threadify.CreateBrowserToken`) for minting short-lived browser capability grants.
* Added private step context support (`StepContext.AddPrivateContext`, `AddContext(data, true)`, and `CheckpointOptions.PrivateKeys`) to vault sensitive values before storage.

## [0.10.0](https://github.com/ThreadifyDev/go-sdk/compare/v0.9.0...v0.10.0) (2026-12-19)

### Added

* Added `Connection.GetProfile`, `Connection.GetProfileSection`, and `Connection.ListProfileEntities` (plus `DataRetriever` methods and typed `ProfileDataResponse`, `ProfileSectionResponse`, and `ProfileEntitiesExportResponse` models) for reading sectioned Entity Profile data and incremental ETL exports over `/v1/profiles`.

## [0.9.0](https://github.com/ThreadifyDev/go-sdk/compare/v0.8.0...v0.9.0) (2026-12-18)

### Changed (breaking)

* Replaced `StepDefinition{TriggerOnly: true}` with `TriggeredStep{Name, Run, ...}` registered via `WithSteps(...)` for Engine-triggered worker steps.

## [0.8.0](https://github.com/ThreadifyDev/go-sdk/compare/v0.7.0...v0.8.0) (2026-12-16)

### Changed (breaking)

* Removed the legacy WebSocket transport and `github.com/gorilla/websocket` dependency; native HTTP/2 gRPC (`/threadify.v1.ThreadifyService/*`) is now the sole SDK transport.

### Fixed

* Fixed transport, history retrieval, and wait edge cases surfaced while enforcing Go cyclomatic complexity checks across the SDK and examples.

## 0.7.0

### Added

* `StepReportError` wraps step reporting failures separately from callback errors; `IsDuplicateError` detects duplicate step rejections.

### Changed (breaking)

* Native HTTP/2 gRPC (`/threadify.v1.ThreadifyService/*`) is now the sole SDK transport, replacing the legacy WebSocket transport and dropping the `github.com/gorilla/websocket` dependency. Commands use typed protobuf RPCs, notifications and triggered steps use the `Watch` server stream, ACKs are unary, and caller cancellation reaches the server. Engine URL prefixes and GraphQL reads are preserved. Multi-instance ingress must preserve session affinity (`x-threadify-session`); no automatic fallback or operation replay occurs.
* Register trigger-only steps with `StepDefinition{TriggerOnly: true}` and `WithSteps`. Queue a run from a rulebook with `ctx.triggerStep(name, input)`.

* Steps now run inside callbacks. Use `thread.Step(name).Run(ctx, fn)`, `conn.Step(key, name).Run(ctx, fn)` or `conn.StepByID(id, name).Run(ctx, fn)`. The callback receives a `*StepContext` and sends one final report on exit. Use `RunWithResult` for acknowledgement and validation, or `RunStep` and `RunStepAs` for typed results.
* Removed `Connection.Record`, `RecordOptions`, `RecordThreadOptions` and the manual `ThreadStep` builder. Supply creation defaults through `ReportOptions.Thread`. Keyed writes require Engine support and never retry as separate operations.

* "Contract" is now "rulebook" everywhere, with no aliases, and needs an Engine with the same rename: `ThreadOptions.Contract` is now `Rulebook`; `WithContract` is now `WithRulebook`; `ContractID`, `ContractName` and `ContractVersion` on `ThreadInstance`, `Notification`, `NotificationData` and archived threads are now `RulebookID`, `RulebookName` and `RulebookVersion`; the `FieldContractName` and `FieldContractID` constants are now `FieldRulebookName` and `FieldRulebookID`.
* `ThreadInstance.Can(ctx, stepName, *CanOptions)` now asks permission before a side effect and returns a `*PermissionGrant`. It runs the rulebook's `before` rules with `CanOptions.Context` and, when allowed, reserves the step for this invocation until it's reported or `grant.Cancel` is called. This is what `WaitFor` used to do. The old read-only `Can(ctx, DecisionCandidate)` is gone.
* `ThreadInstance.WaitFor(ctx, stepName, *WaitForOptions)` now looks back: it returns once the latest report of the step (or the exact `WaitForOptions.StepID` event) succeeded and every rule on it passed, and returns `THREADIFY_VALIDATION_VIOLATED`, the new `THREADIFY_STEP_FAILED`, or `THREADIFY_VALIDATION_UNAVAILABLE` otherwise.
* `WaitOptions.InvocationID` is removed; use `CanOptions.InvocationID`.

### Removed

* The `otel` sub-module (`otel.SpanExporter` and `otel.Mark`; moved to standalone `threadify-otel`).
* `Should`, `Next`, `WaitForValidation`, `DecisionCandidate`, `CanDecision`, `ShouldDecision`, `NextDecision` and `NextPath`. Use `WaitFor` with `WaitForOptions{StepID: ...}` in place of `WaitForValidation`.

### Fixed

* `ArchivedStep.SubSteps` now passes `$threadId: ID!` to match the Engine GraphQL schema.
* Step and rule notification subscriptions now send the Engine's `step.*` and `rule.*` event types. Translating these into source labels (`execution.*` and `validation.*`) prevented callbacks from receiving live events.

Needs an Engine that supports the `can` action and looking-back `waitFor`.

## [0.5.0](https://github.com/ThreadifyDev/go-sdk/compare/v0.4.0...v0.5.0) (2026-12-05)

### Added

* `Connection.Record(ctx, threadKey, stepName, RecordOptions{...})` creates or resumes the thread and records the step in one message. Use it when nothing else needs the thread handle: a process that closes or exits mid-report can no longer leave a thread with no step. `RecordOptions` holds `Status`, `Context`, `Message`, `IdempotencyKey`, `ServiceName`, `Thread` (`RecordThreadOptions`: `Label`, `Contract`, `Role`, `Refs`, `Tags`), `WaitFor` and `Timeout`. Needs an Engine that accepts `threadKey` on `recordThreadEvent`; older Engines return `CodeUnsupportedEngine`.
* `Connection.Shutdown(ctx)` closes after requests already sent have their replies, or when `ctx` ends.
* `StepResult.ThreadKey`, set by `Record`.
* Team-scoped thread joining and OpenTelemetry correlation: `Connection.Join` supports signed invite tokens via `WithJoinToken` (rejecting conflicting `WithJoinToken` + `WithJoinThreadID`) and surfaces `invite_required` errors for cross-team plain IDs. `otel.SpanExporter` supports `threadify.thread_token`, rejects conflicting token/thread ID attributes, and never auto-completes threads joined by explicit token or ID.

### Fixed

* `Close()` waits up to `DefaultCloseTimeout` (5s) for requests already sent, such as a `Thread` call and the step that follows it. Previously it cut the transport immediately, so a concurrent report could lose its step.
* `Connection.Join` now correlates responses by `requestId` so concurrent joins and unrelated error frames cannot interfere.
* `InviteResponse.ExpiresAt` now decodes numeric Unix timestamp values returned by the Engine into RFC3339 strings.

## [0.4.0](https://github.com/ThreadifyDev/go-sdk/compare/v0.3.0...v0.4.0) (2026-12-04)

### Breaking changes

* The Engine URL is now a required parameter: `Connect(ctx, engineURL, apiKey, opts...)`, and `Config.EngineURL` is required for `Create`. There is no default hosted Engine any more; the SDK derives the WebSocket and GraphQL paths from the URL.
* Remove `WithEngineURL`, `WithWSURL` and `WithGraphQLURL`, the `EngineURL`, `WSURL` and `GraphQLURL` fields of `ConnectOptions`, and `Config.WSURL` / `Config.GraphQLURL`.
* `ThreadInstance.WaitFor` now asks the Engine for permission to run a step and returns a `*PermissionGrant`. The previous behaviour, waiting for a notification, is `WaitForNotification`.
* Remove `ThreadStep.AddPrivateContext`. Threadify has no private context; use `AddContext`.

### Added

* Decision helpers on threads: `Can`, `Should` and `Next` return typed `CanDecision`, `ShouldDecision` and `NextDecision` results.
* `Connection.Thread(ctx, threadKey, ...)` creates or resumes a thread by your own key.
* The OpenTelemetry exporter correlates spans to threads by workflow reference and `threadify.thread_key`.
* `Subscribe` and `Unsubscribe` accept the rulebook spelling of thread events: `$thread.completed`, `$thread.cancelled` and `$thread.*` work the same as `thread.completed`, `thread.cancelled` and `thread.*`.

### Changed

* Values are no longer sent twice as `private_<key>` fields.

## [0.3.0](https://github.com/ThreadifyDev/go-sdk/compare/v0.2.1...v0.3.0) (2026-07-18)

### Added

* Add SDK-managed request timeouts for WebSocket request/response operations and GraphQL queries, with a one-second default.
* Add `WithRequestTimeout` to configure the default while preserving shorter caller deadlines and cancellation.

### Changed

* Allow callers to use `context.Background()` for ordinary SDK operations without manually creating a timeout for every request.
* Centralize WebSocket context validation and request timeout handling at the connection boundary.

### Fixed

* Prevent nil, cancelled, or expired contexts from sending thread and step requests.
* Preserve local subscription state when an unsubscribe request cannot be sent.
* Update the OTEL exporter to attach span references through `ThreadInstance.AddRefs` after the step-level refs API was removed.

## [0.2.0](https://github.com/creativeJoe007/ThreadifyEngine/compare/threadify-sdk-go-v0.1.0...threadify-sdk-go-v0.2.0) (2026-02-19)


### Features

* Configure automated releases for Go and Python SDKs, update Go … ([ac7c46d](https://github.com/creativeJoe007/ThreadifyEngine/commit/ac7c46d658c2bc3b91ceff5d629851d89825d3b9))
* Configure automated releases for Go and Python SDKs, update Go module import path, and add versioning. ([6dbcf36](https://github.com/creativeJoe007/ThreadifyEngine/commit/6dbcf360eeeb0bf7edeab9db9a26c84bdff3da18))
* implemented golang sdk ([17dcacd](https://github.com/creativeJoe007/ThreadifyEngine/commit/17dcacde87ebddb65cef66c2d229f9a92ac9a594))
* improve Go and Python SDK step method chaining by propagating errors internally rather than returning them directly. ([fa3199b](https://github.com/creativeJoe007/ThreadifyEngine/commit/fa3199b419c9415681126a3c17ded69cd9a69ba0))
* Introduce basic usage and notification examples for Python and Go SDKs, alongside new thread tests and CI/CD workflow updates. ([755b3e3](https://github.com/creativeJoe007/ThreadifyEngine/commit/755b3e35cd21b0e76457add21d17db90afff344d))
