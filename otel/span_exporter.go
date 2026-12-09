package otel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	threadify "github.com/ThreadifyDev/go-sdk"
)

// MarkOptions configures optional Threadify attributes set by Mark on an OpenTelemetry span.
type MarkOptions struct {
	ThreadKey string
	Context   map[string]any
}

// Mark annotates an OpenTelemetry span as a Threadify step (`threadify.step_name`),
// optionally attaching `threadify.thread_key` and `threadify.context.<k>` attributes.
// Marked spans appear in Connectors -> OpenTelemetry ticked by default.
//
// It returns an error, and sets nothing, when stepName is empty or a ThreadKey is
// blank or longer than 1024 bytes, like the JavaScript and Python helpers. An
// empty ThreadKey means none. A nil span is a no-op.
func Mark(span trace.Span, stepName string, opts ...MarkOptions) error {
	if span == nil {
		return nil
	}
	step := strings.TrimSpace(stepName)
	if step == "" {
		return errors.New("stepName must be a non-empty string")
	}
	attrs := []attribute.KeyValue{attribute.String("threadify.step_name", step)}
	for _, opt := range opts {
		if opt.ThreadKey != "" {
			tk := strings.TrimSpace(opt.ThreadKey)
			if tk == "" {
				return errors.New("threadKey must be a non-empty string")
			}
			if len(tk) > 1024 {
				return errors.New("threadKey must be at most 1024 UTF-8 bytes")
			}
			attrs = append(attrs, attribute.String("threadify.thread_key", tk))
		}
		for k, v := range opt.Context {
			key := strings.TrimSpace(k)
			if key == "" || v == nil {
				continue
			}
			attrs = append(attrs, anyToAttribute("threadify.context."+key, v))
		}
	}
	span.SetAttributes(attrs...)
	return nil
}

func anyToAttribute(key string, val any) attribute.KeyValue {
	switch v := val.(type) {
	case string:
		return attribute.String(key, v)
	case bool:
		return attribute.Bool(key, v)
	case int:
		return attribute.Int(key, v)
	case int64:
		return attribute.Int64(key, v)
	case float64:
		return attribute.Float64(key, v)
	case []string:
		return attribute.StringSlice(key, v)
	default:
		if raw, err := json.Marshal(v); err == nil {
			return attribute.String(key, string(raw))
		}
		return attribute.String(key, fmt.Sprint(v))
	}
}

type cachedThreadEntry struct {
	thread *threadify.ThreadInstance
}

type cachedRefEntry struct {
	ref string
}

// SpanExporter translates OpenTelemetry spans into Threadify threads and steps.
type SpanExporter struct {
	conn     *threadify.Connection
	options  SpanExporterOptions
	cacheTTL time.Duration

	startMu              sync.Mutex
	mu                   sync.Mutex
	nextGen              uint64
	traceThreadMap       map[string]*cachedThreadEntry
	traceReferences      map[string]*cachedRefEntry
	explicitTargetTraces map[string]uint64
}

type SpanExporterOptions struct {
	// UseWorkflowRunID defaults to true when nil; explicit threadKey attributes take precedence.
	UseWorkflowRunID *bool
	Refs             []string
	RefsMap          map[string]string
	Filters          []string
}

// NewSpanExporter creates a new OpenTelemetry exporter for Threadify.
func NewSpanExporter(conn *threadify.Connection, opts SpanExporterOptions) *SpanExporter {
	if opts.Refs == nil {
		opts.Refs = []string{}
	}
	if opts.Filters == nil {
		opts.Filters = []string{}
	}
	return &SpanExporter{
		conn:                 conn,
		options:              opts,
		cacheTTL:             10 * time.Minute,
		traceThreadMap:       make(map[string]*cachedThreadEntry),
		traceReferences:      make(map[string]*cachedRefEntry),
		explicitTargetTraces: make(map[string]uint64),
	}
}

// ExportSpans converts spans to Threadify events.
func (e *SpanExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	if !e.conn.IsConnected() {
		return fmt.Errorf("threadify connection is not open")
	}

	completions := make(map[string]func() error)
	for _, span := range spans {
		if e.shouldDrop(span.Name()) {
			continue
		}
		if err := e.processSpan(ctx, span, completions); err != nil {
			return err
		}
	}
	for _, complete := range completions {
		if err := complete(); err != nil {
			return err
		}
	}
	return nil
}

// Shutdown does nothing for now as the connection handles its own closure.
func (e *SpanExporter) Shutdown(ctx context.Context) error {
	return nil
}

func (e *SpanExporter) processSpan(ctx context.Context, span sdktrace.ReadOnlySpan, completions map[string]func() error) error {
	traceID := span.SpanContext().TraceID().String()
	mergedAttrs := mergedSpanAttributes(span)
	thread, err := e.resolveThread(ctx, span, mergedAttrs)
	if err != nil {
		return err
	}

	stepName := attrString(span.Attributes(), "threadify.step_name")
	if stepName == "" {
		stepName = span.Name()
	}

	step := thread.Step(stepName).IdempotencyKey("otel:" + traceID + ":" + span.SpanContext().SpanID().String())

	contextData := make(map[string]any)
	refs := map[string]string{"otel_trace_id": traceID, "otel_span_id": span.SpanContext().SpanID().String()}

	threadKey, err := e.threadKeyFromAttrs(traceID, mergedAttrs)
	if err != nil {
		return err
	}
	if threadKey != "" {
		delete(refs, "otel_trace_id")
	}
	contextData["otel.trace_id"] = traceID
	contextData["otel.span_id"] = span.SpanContext().SpanID().String()
	refKeys := refKeySet(e.options.Refs)
	skipKeys := map[string]bool{
		"threadify.thread_key":   true,
		"threadify.thread_token": true,
		"threadify.thread_id":    true,
		"threadify.contract":     true,
		"threadify.label":        true,
		"threadify.step_name":    true,
		"threadify.role":         true,
		"threadify.service":      true,
		"threadify.tags":         true,
	}

	for _, attr := range span.Attributes() {
		key := string(attr.Key)
		if skipKeys[key] {
			continue
		}

		if refKeys[key] || e.options.RefsMap[key] != "" || hasPrefix(key, "threadify.ref.") {
			refKey := key
			if mapped := e.options.RefsMap[key]; mapped != "" {
				refKey = mapped
			}
			if hasPrefix(key, "threadify.ref.") {
				refKey = key[len("threadify.ref."):]
			}
			if refKey != "threadify.thread_key" {
				refs[refKey] = attrValueToString(attr.Value)
			}
		} else if hasPrefix(key, "threadify.context.") {
			contextData[key[len("threadify.context."):]] = attrValueToAny(attr.Value)
		} else {
			contextData[key] = attrValueToAny(attr.Value)
		}
	}

	step.RecordedTimes(span.StartTime(), span.EndTime())

	if len(contextData) > 0 {
		step.AddContext(contextData)
	}
	if len(refs) > 0 {
		if err := thread.AddRefs(ctx, refs); err != nil {
			return fmt.Errorf("add span refs: %w", err)
		}
	}

	for _, evt := range span.Events() {
		payload := make(map[string]any, len(evt.Attributes))
		for _, attr := range evt.Attributes {
			payload[string(attr.Key)] = attrValueToAny(attr.Value)
		}
		step.SubStepAt(evt.Name, payload, evt.Time)
	}

	statusCode := span.Status().Code
	var targetStatus string
	var message string

	switch {
	case statusCode == 2: // Error
		targetStatus = "failed"
		message = span.Status().Description
		if message == "" {
			message = "Span ended with error status"
		}
	default:
		targetStatus = "success"
		message = span.Status().Description
	}

	var resultErr error
	if targetStatus == "success" {
		_, resultErr = step.Success(ctx, message)
	} else {
		_, resultErr = step.Failed(ctx, message)
	}

	if resultErr != nil {
		return resultErr
	}
	parentSpanID := span.Parent().SpanID()
	explicitTarget := trimmedAttrString(mergedAttrs, "threadify.thread_token") != "" ||
		trimmedAttrString(mergedAttrs, "threadify.thread_id") != "" ||
		e.isExplicitTargetTrace(traceID)
	if thread.ContractName == "" && thread.ContractID == "" && !explicitTarget &&
		((!parentSpanID.IsValid() && threadKey == "") || (threadKey != "" && attrBool(span.Attributes(), "threadify.run.complete"))) {
		e.mu.Lock()
		cachedEntry := e.traceThreadMap[traceID]
		e.mu.Unlock()
		completions[thread.ThreadID] = func() error {
			if targetStatus == "success" {
				_, resultErr = thread.Complete(ctx, "Root span completed successfully")
			} else {
				_, resultErr = thread.Cancel(ctx, message)
			}
			if resultErr == nil {
				e.mu.Lock()
				if e.traceThreadMap[traceID] == cachedEntry {
					delete(e.traceThreadMap, traceID)
				}
				e.mu.Unlock()
			}
			return resultErr
		}
	}

	return resultErr
}

func (e *SpanExporter) resolveThread(ctx context.Context, span sdktrace.ReadOnlySpan, attrs []attribute.KeyValue) (*threadify.ThreadInstance, error) {
	e.startMu.Lock()
	defer e.startMu.Unlock()
	traceID := span.SpanContext().TraceID().String()
	threadToken := trimmedAttrString(attrs, "threadify.thread_token")
	explicitThreadID := trimmedAttrString(attrs, "threadify.thread_id")

	if threadToken != "" {
		if thread, ok := e.getCachedThread(traceID); ok {
			if explicitThreadID != "" && thread.ThreadID != explicitThreadID {
				return nil, fmt.Errorf("threadify.thread_token conflicts with threadify.thread_id")
			}
			e.markExplicitTargetTrace(traceID)
			return thread, nil
		}
		thread, err := e.conn.Join(ctx, threadify.WithJoinToken(threadToken))
		if err != nil {
			return nil, err
		}
		if explicitThreadID != "" && thread.ThreadID != explicitThreadID {
			return nil, fmt.Errorf("threadify.thread_token conflicts with threadify.thread_id")
		}
		e.cacheThread(traceID, thread, true)
		return thread, nil
	}

	threadKey, err := e.threadKeyFromAttrs(traceID, attrs)
	if err != nil {
		return nil, err
	}
	if threadKey != "" {
		label := attrString(attrs, "threadify.label")
		if label == "" {
			label = span.Name()
		}
		opts := threadify.ThreadOptions{
			Label: label, Contract: attrString(attrs, "threadify.contract"),
			Role: attrString(attrs, "threadify.role"), ServiceName: attrString(attrs, "threadify.service"),
			Refs: map[string]string{"otel_trace_id": traceID}, Tags: attrStringSlice(attrs, "threadify.tags"),
		}
		thread, err := e.conn.Thread(ctx, threadKey, opts)
		if err == nil {
			e.rememberReference(traceID, threadKey)
		}
		return thread, err
	}

	if thread, ok := e.getCachedThread(traceID); ok {
		if explicitThreadID != "" && thread.ThreadID != "" && thread.ThreadID != explicitThreadID {
			return nil, fmt.Errorf("threadify.thread_id conflicts with the thread already bound to this trace")
		}
		if explicitThreadID != "" {
			e.markExplicitTargetTrace(traceID)
		}
		return thread, nil
	}

	if explicitThreadID != "" {
		role := attrString(span.Attributes(), "threadify.role")
		if role == "" {
			role = "participant"
		}
		thread, err := e.conn.Join(ctx, threadify.WithJoinThreadID(explicitThreadID), threadify.WithJoinRole(role))
		if err != nil {
			return nil, err
		}
		e.cacheThread(traceID, thread, true)
		return thread, nil
	}

	contractName := attrString(span.Attributes(), "threadify.contract")
	label := attrString(span.Attributes(), "threadify.label")
	if label == "" {
		label = span.Name()
	}
	serviceName := attrString(span.Attributes(), "threadify.service")

	opts := []threadify.StartOption{threadify.WithRefs(map[string]any{"otel_trace_id": traceID})}
	if role := attrString(span.Attributes(), "threadify.role"); role != "" {
		opts = append(opts, threadify.WithRole(role))
	}
	if serviceName != "" {
		opts = append(opts, threadify.WithService(serviceName))
	}
	if tags := attrStringSlice(span.Attributes(), "threadify.tags"); len(tags) > 0 {
		opts = append(opts, threadify.WithTags(tags...))
	}
	if contractName != "" {
		opts = append(opts, threadify.WithContract(contractName))
	}

	// Trace-only fallback intentionally uses startThread: the Engine maintains its
	// trace-ID correlation namespace separately from application threadKey values.
	thread, err := e.conn.Start(ctx, label, opts...)
	if err != nil {
		return nil, err
	}

	if thread.ThreadKey != "" {
		e.rememberReference(traceID, thread.ThreadKey)
	}
	e.cacheThread(traceID, thread, false)
	return thread, nil
}

func (e *SpanExporter) ttlLocked() time.Duration {
	if e.cacheTTL <= 0 {
		return 10 * time.Minute
	}
	return e.cacheTTL
}

func (e *SpanExporter) getCachedThread(traceID string) (*threadify.ThreadInstance, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if entry, ok := e.traceThreadMap[traceID]; ok {
		return entry.thread, true
	}
	return nil, false
}

func (e *SpanExporter) isExplicitTargetTrace(traceID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, ok := e.explicitTargetTraces[traceID]
	return ok
}

func (e *SpanExporter) markExplicitTargetTrace(traceID string) {
	e.mu.Lock()
	e.nextGen++
	gen := e.nextGen
	e.explicitTargetTraces[traceID] = gen
	ttl := e.ttlLocked()
	e.mu.Unlock()

	time.AfterFunc(ttl, func() {
		e.mu.Lock()
		if e.explicitTargetTraces[traceID] == gen {
			delete(e.explicitTargetTraces, traceID)
		}
		e.mu.Unlock()
	})
}

func (e *SpanExporter) cacheThread(traceID string, thread *threadify.ThreadInstance, explicit bool) {
	entry := &cachedThreadEntry{thread: thread}
	var gen uint64
	e.mu.Lock()
	e.traceThreadMap[traceID] = entry
	if explicit {
		e.nextGen++
		gen = e.nextGen
		e.explicitTargetTraces[traceID] = gen
	}
	ttl := e.ttlLocked()
	e.mu.Unlock()

	time.AfterFunc(ttl, func() {
		e.mu.Lock()
		if e.traceThreadMap[traceID] == entry {
			delete(e.traceThreadMap, traceID)
		}
		if gen != 0 && e.explicitTargetTraces[traceID] == gen {
			delete(e.explicitTargetTraces, traceID)
		}
		e.mu.Unlock()
	})
}

func refKeySet(refs []string) map[string]bool {
	m := make(map[string]bool, len(refs))
	for _, r := range refs {
		m[r] = true
	}
	return m
}

func attrString(attrs []attribute.KeyValue, key string) string {
	for _, attr := range attrs {
		if string(attr.Key) == key {
			return attr.Value.AsString()
		}
	}
	return ""
}

func trimmedAttrString(attrs []attribute.KeyValue, key string) string {
	return strings.TrimSpace(attrString(attrs, key))
}

func attrStringSlice(attrs []attribute.KeyValue, key string) []string {
	for _, attr := range attrs {
		if string(attr.Key) != key {
			continue
		}
		switch attr.Value.Type() {
		case attribute.STRINGSLICE:
			return attr.Value.AsStringSlice()
		case attribute.STRING:
			if s := attr.Value.AsString(); s != "" {
				return []string{s}
			}
		}
	}
	return nil
}

func attrValueToAny(v attribute.Value) any {
	switch v.Type() {
	case attribute.BOOL:
		return v.AsBool()
	case attribute.INT64:
		return v.AsInt64()
	case attribute.FLOAT64:
		return v.AsFloat64()
	case attribute.STRING:
		return v.AsString()
	case attribute.BOOLSLICE:
		return v.AsBoolSlice()
	case attribute.INT64SLICE:
		return v.AsInt64Slice()
	case attribute.FLOAT64SLICE:
		return v.AsFloat64Slice()
	case attribute.STRINGSLICE:
		return v.AsStringSlice()
	default:
		return v.AsString()
	}
}

func attrValueToString(v attribute.Value) string {
	switch v.Type() {
	case attribute.STRING:
		return v.AsString()
	default:
		return fmt.Sprintf("%v", attrValueToAny(v))
	}
}

func hasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}

func (e *SpanExporter) shouldDrop(name string) bool {
	for _, filter := range e.options.Filters {
		if filter == "" {
			continue
		}
		if strings.HasSuffix(filter, "*") {
			prefix := filter[:len(filter)-1]
			if strings.HasPrefix(name, prefix) {
				return true
			}
			continue
		}
		if name == filter {
			return true
		}
	}
	return false
}

var _ sdktrace.SpanExporter = (*SpanExporter)(nil)

// threadKey resolves caller-controlled identity without treating names as correlation.
func (e *SpanExporter) threadKey(span sdktrace.ReadOnlySpan) (string, error) {
	return e.threadKeyFromAttrs(span.SpanContext().TraceID().String(), mergedSpanAttributes(span))
}

func (e *SpanExporter) threadKeyFromAttrs(traceID string, attrs []attribute.KeyValue) (string, error) {
	if trimmedAttrString(attrs, "threadify.thread_token") != "" ||
		trimmedAttrString(attrs, "threadify.thread_id") != "" ||
		e.isExplicitTargetTrace(traceID) {
		return "", nil
	}
	set := attribute.NewSet(attrs...)
	keys := []string{"threadify.thread_key"}
	if e.options.UseWorkflowRunID == nil || *e.options.UseWorkflowRunID {
		keys = append(keys, "workflow.run_id")
	}
	for _, key := range keys {
		value, ok := set.Value(attribute.Key(key))
		if !ok {
			continue
		}
		if value.Type() != attribute.STRING {
			return "", fmt.Errorf("%s must be a string", key)
		}
		ref := strings.TrimSpace(value.AsString())
		if len(ref) > 1024 {
			return "", fmt.Errorf("%s exceeds 1024 bytes", key)
		}
		if ref != "" {
			return ref, nil
		}
		if key == "threadify.thread_key" {
			return "", fmt.Errorf("threadKey must be a non-empty string")
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if entry, ok := e.traceReferences[traceID]; ok {
		return entry.ref, nil
	}
	return "", nil
}

func attrBool(attrs []attribute.KeyValue, key string) bool {
	for _, attr := range attrs {
		if string(attr.Key) == key {
			return attr.Value.Type() == attribute.BOOL && attr.Value.AsBool()
		}
	}
	return false
}

func (e *SpanExporter) rememberReference(traceID, ref string) {
	e.mu.Lock()
	if _, ok := e.traceReferences[traceID]; ok {
		e.mu.Unlock()
		return
	}
	entry := &cachedRefEntry{ref: ref}
	e.traceReferences[traceID] = entry
	ttl := e.ttlLocked()
	e.mu.Unlock()

	time.AfterFunc(ttl, func() {
		e.mu.Lock()
		if e.traceReferences[traceID] == entry {
			delete(e.traceReferences, traceID)
		}
		e.mu.Unlock()
	})
}

func mergedSpanAttributes(span sdktrace.ReadOnlySpan) []attribute.KeyValue {
	var attrs []attribute.KeyValue
	if span.Resource() != nil {
		attrs = append(attrs, span.Resource().Attributes()...)
	}
	attrs = append(attrs, span.Attributes()...)
	set := attribute.NewSet(attrs...)
	return set.ToSlice()
}
