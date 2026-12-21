package threadify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultStepConcurrency   = 10
	minStepConcurrency       = 1
	maxStepConcurrency       = 100
	defaultJobHeartbeatMs    = 20_000
	jobStepRPCTimeout        = 30 * time.Second
	jobCompleteRPCTimeout    = 30 * time.Second
	jobHeartbeatRPCTimeout   = 10 * time.Second
	jobFailRPCTimeout        = 10 * time.Second
	jobReleaseRPCTimeout     = 5 * time.Second
	jobLeaseLostErrorCode    = "lease_lost"
	jobNameConflictErrorCode = "job_name_conflict"
	fieldRunID               = "runId"
	fieldLeaseToken          = "leaseToken"
)

// ErrJobLeaseLost is returned by TriggeredStepContext.Step when the Engine has revoked
// the worker's lease for the current run.
var ErrJobLeaseLost = errors.New("job lease lost")

// NonRetryableError marks a job failure that must not be retried by the Engine.
type NonRetryableError struct {
	Message string
	Cause   error
}

func (e *NonRetryableError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return "non-retryable job error"
}

func (e *NonRetryableError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// NewNonRetryableError returns an error that causes the Engine to fail the job
// run immediately without scheduling retries.
func NewNonRetryableError(message string) *NonRetryableError {
	if message == "" {
		message = "Non-retryable job error"
	}
	return &NonRetryableError{Message: message}
}

// NonRetryable wraps an existing error so the Engine fails the job run
// immediately without retrying.
func NonRetryable(err error) error {
	if err == nil {
		return nil
	}
	var existing *NonRetryableError
	if errors.As(err, &existing) {
		return err
	}
	return &NonRetryableError{Message: err.Error(), Cause: err}
}

// IsNonRetryableError reports whether err (or any error in its chain) is a
// NonRetryableError.
func IsNonRetryableError(err error) bool {
	var target *NonRetryableError
	return errors.As(err, &target)
}

// StepRetryOptions configures retry attempts and backoff for a triggered step.
type StepRetryOptions struct {
	Attempts int
	Backoff  time.Duration
}

// TriggeredStep registers a named callback with WithSteps. Only an Engine
// dispatch executes it. The callback result must be JSON serializable.
type TriggeredStep struct {
	Name        string
	Description string
	Version     string
	InputSchema map[string]any
	Timeout     time.Duration
	Retries     *StepRetryOptions
	Run         func(ctx *TriggeredStepContext) (any, error)
}

type compiledJob struct {
	name           string
	description    string
	version        string
	inputSchema    map[string]any
	timeoutMs      int
	retryAttempts  int
	retryBackoffMs int
	run            func(ctx *TriggeredStepContext) (any, error)
}

func compileJob(j *TriggeredStep) (*compiledJob, error) {
	trimmed := strings.TrimSpace(j.Name)
	if trimmed == "" {
		return nil, fmt.Errorf("step name must be non-empty")
	}
	if j.Run == nil {
		return nil, fmt.Errorf("step %q requires a Run function", trimmed)
	}
	timeoutMs, err := durationToMs(j.Timeout, fmt.Sprintf("step %q timeout", trimmed))
	if err != nil {
		return nil, err
	}
	retryAttempts, retryBackoffMs, err := compileJobRetries(trimmed, j.Retries)
	if err != nil {
		return nil, err
	}
	inputSchema, err := compileJobInputSchema(trimmed, j.InputSchema)
	if err != nil {
		return nil, err
	}
	return &compiledJob{
		name:           trimmed,
		description:    j.Description,
		version:        strings.TrimSpace(j.Version),
		inputSchema:    inputSchema,
		timeoutMs:      timeoutMs,
		retryAttempts:  retryAttempts,
		retryBackoffMs: retryBackoffMs,
		run:            j.Run,
	}, nil
}

func durationToMs(d time.Duration, label string) (int, error) {
	if d < 0 {
		return 0, fmt.Errorf("%s must be non-negative", label)
	}
	if d == 0 {
		return 0, nil
	}
	ms := int(d / time.Millisecond)
	if ms <= 0 {
		return 0, fmt.Errorf("%s must be at least 1ms", label)
	}
	return ms, nil
}

func compileJobRetries(jobName string, retries *StepRetryOptions) (attempts, backoffMs int, err error) {
	if retries == nil {
		return 0, 0, nil
	}
	if retries.Attempts < 0 {
		return 0, 0, fmt.Errorf("step %q retries.attempts must be a positive integer", jobName)
	}
	backoffMs, err = durationToMs(retries.Backoff, fmt.Sprintf("step %q retries.backoff", jobName))
	if err != nil {
		return 0, 0, err
	}
	return retries.Attempts, backoffMs, nil
}

func compileJobInputSchema(jobName string, schema map[string]any) (map[string]any, error) {
	if schema == nil {
		return nil, nil
	}
	norm, _, err := normalizeJobJSON(schema, fmt.Sprintf("step %q inputSchema", jobName))
	if err != nil {
		return nil, err
	}
	m, ok := norm.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("step %q inputSchema must be a JSON object", jobName)
	}
	return m, nil
}

// JobSnapshotStep represents one recorded step in the thread snapshot supplied
// to an app job run.
type JobSnapshotStep struct {
	Name    string         `json:"name"`
	Status  string         `json:"status"`
	Context map[string]any `json:"context"`
	Actor   string         `json:"actor"`
	Service string         `json:"service"`
	At      string         `json:"at"`
	Retries int            `json:"retries"`
}

// JobThreadSnapshot is the read-only thread view available inside a job run.
type JobThreadSnapshot struct {
	ID        string            `json:"id"`
	Rulebook  string            `json:"rulebook"`
	Status    string            `json:"status"`
	StartedAt string            `json:"startedAt"`
	ParentID  string            `json:"parentId"`
	Refs      map[string]string `json:"refs"`
	Tags      []string          `json:"tags"`
	Steps     []JobSnapshotStep `json:"steps"`
}

// Step returns the most recent step with the given name, or nil if absent.
func (s *JobThreadSnapshot) Step(name string) *JobSnapshotStep {
	if s == nil {
		return nil
	}
	for i := len(s.Steps) - 1; i >= 0; i-- {
		if s.Steps[i].Name == name {
			cp := s.Steps[i]
			return &cp
		}
	}
	return nil
}

// StepsNamed returns all steps with the given name in chronological order.
func (s *JobThreadSnapshot) StepsNamed(name string) []JobSnapshotStep {
	if s == nil {
		return nil
	}
	var out []JobSnapshotStep
	for _, st := range s.Steps {
		if st.Name == name {
			out = append(out, st)
		}
	}
	return out
}

// Has reports whether at least one step with the given name exists on the thread.
func (s *JobThreadSnapshot) Has(name string) bool {
	return s.Step(name) != nil
}

// Succeeded reports whether the latest step with the given name succeeded.
func (s *JobThreadSnapshot) Succeeded(name string) bool {
	st := s.Step(name)
	return st != nil && st.Status == StatusSuccess
}

// JobTriggerInfo describes the rulebook event that triggered the job run.
type JobTriggerInfo struct {
	Rulebook        string `json:"rulebook"`
	RulebookVersion int    `json:"rulebookVersion"`
	Rule            string `json:"rule"`
	TriggerType     string `json:"triggerType"`
	EventID         string `json:"eventId"`
	StepName        string `json:"stepName,omitempty"`
}

// JobRunMeta holds metadata about the current attempt of a job run.
type JobRunMeta struct {
	ID      string `json:"id"`
	Attempt int    `json:"attempt"`
	Version string `json:"version"`
}

// CheckpointOptions configures optional context, refs, and privacy overrides when
// checkpointing a step via TriggeredStepContext.Step.
type CheckpointOptions struct {
	Context     func(result any) (map[string]any, error)
	Refs        func(result any) (map[string]string, error)
	PrivateKeys []string
}

// TriggeredStepContext is passed to a registered step and provides run metadata,
// input, thread snapshot, lease-bound cancellation context, and durable
// checkpointing via Step.
type TriggeredStepContext struct {
	scope   *StepContext
	RunID   string
	Run     JobRunMeta
	Input   map[string]any
	Trigger JobTriggerInfo
	Thread  *JobThreadSnapshot

	ctx        context.Context
	conn       *Connection
	leaseToken string
	entry      *appJobRunEntry

	stepMu  sync.Mutex
	stepSeq int
}

// These methods share the immediate step outcome and context semantics.
func (jc *TriggeredStepContext) Success(messageOrData ...any)   { jc.scope.Success(messageOrData...) }
func (jc *TriggeredStepContext) Failed(messageOrData ...any)    { jc.scope.Failed(messageOrData...) }
func (jc *TriggeredStepContext) Error(messageOrData ...any)                    { jc.scope.Error(messageOrData...) }
func (jc *TriggeredStepContext) AddContext(data map[string]any, priv ...bool) { jc.scope.AddContext(data, priv...) }
func (jc *TriggeredStepContext) AddPrivateContext(data map[string]any)        { jc.scope.AddContext(data, true) }

// Context returns a context.Context that is canceled when the worker loses its
// lease for this run or begins shutting down.
func (jc *TriggeredStepContext) Context() context.Context {
	if jc == nil || jc.ctx == nil {
		return context.Background()
	}
	return jc.ctx
}

// Step runs a durable, checkpointed step within the job. If this step sequence
// was already saved by a previous attempt, fn is skipped and the checkpointed
// result is returned.
func (jc *TriggeredStepContext) Step(name string, fn func(context.Context) (any, error), opts ...CheckpointOptions) (any, error) {
	trimmedName, seq, err := jc.nextStepSeq(name, fn)
	if err != nil {
		return nil, err
	}
	cached, hit, err := jc.loadStep(seq, trimmedName)
	if err != nil {
		return nil, err
	}
	if hit {
		return cached, nil
	}
	rawResult, err := fn(jc.Context())
	if err != nil {
		return nil, err
	}
	return jc.checkpointStep(seq, trimmedName, rawResult, opts)
}

func (jc *TriggeredStepContext) nextStepSeq(name string, fn func(context.Context) (any, error)) (trimmedName string, seq int, err error) {
	trimmedName = strings.TrimSpace(name)
	if trimmedName == "" {
		return "", 0, fmt.Errorf("ctx.Step requires a non-empty step name")
	}
	if fn == nil {
		return "", 0, fmt.Errorf("ctx.Step(%q) requires a non-nil callback", trimmedName)
	}
	if jc.entry.isLeaseLost() {
		return "", 0, ErrJobLeaseLost
	}

	jc.stepMu.Lock()
	defer jc.stepMu.Unlock()
	if jc.stepSeq >= 0 && trimmedName == jc.entry.jobName {
		return "", 0, NewNonRetryableError("a checkpoint cannot repeat its parent step name")
	}
	jc.stepSeq++
	return trimmedName, jc.stepSeq, nil
}

func (jc *TriggeredStepContext) loadStep(seq int, stepName string) (result any, hit bool, err error) {
	loaded, err := jc.conn.correlatedRequest(jc.Context(), map[string]any{
		FieldAction:     ActionJobStepLoad,
		fieldRunID:      jc.RunID,
		fieldLeaseToken: jc.leaseToken,
		"seq":           seq,
		FieldStepName:   stepName,
	}, jobStepRPCTimeout)
	if err != nil {
		if isLeaseLostErr(err) {
			jc.entry.markLeaseLost()
			return nil, false, ErrJobLeaseLost
		}
		return nil, false, err
	}
	return loaded["result"], asBool(loaded["hit"]), nil
}

func (jc *TriggeredStepContext) checkpointStep(seq int, stepName string, rawResult any, opts []CheckpointOptions) (any, error) {
	normalizedRes, hasVal, err := normalizeJobJSON(rawResult, fmt.Sprintf("step %q result", stepName))
	if err != nil {
		return nil, err
	}

	var opt CheckpointOptions
	if len(opts) > 0 {
		opt = opts[0]
	}

	contextVal, wrappedResult, hasCustomContext, err := buildJobStepContext(stepName, normalizedRes, hasVal, opt.Context)
	if err != nil {
		return nil, err
	}
	refsVal, err := buildJobStepRefs(stepName, normalizedRes, opt.Refs)
	if err != nil {
		return nil, err
	}

	if _, err := jc.saveStep(seq, stepName, normalizedRes, contextVal, refsVal, opt.PrivateKeys, wrappedResult, hasCustomContext); err != nil {
		return nil, err
	}

	return normalizedRes, nil
}

func (jc *TriggeredStepContext) saveStep(
	seq int,
	stepName string,
	normalizedRes any,
	contextVal map[string]any,
	refsVal map[string]string,
	privateKeys []string,
	wrappedResult bool,
	hasCustomContext bool,
) (map[string]any, error) {
	saveMsg := map[string]any{
		FieldAction:        ActionJobStepSave,
		fieldRunID:         jc.RunID,
		fieldLeaseToken:    jc.leaseToken,
		"seq":              seq,
		FieldStepName:      stepName,
		"result":           normalizedRes,
		FieldContext:       contextVal,
		"wrappedResult":    wrappedResult,
		"hasCustomContext": hasCustomContext,
	}
	if len(refsVal) > 0 {
		saveMsg[FieldRefs] = refsVal
	}
	if len(privateKeys) > 0 {
		pkeys := make([]string, len(privateKeys))
		copy(pkeys, privateKeys)
		saveMsg["privateKeys"] = pkeys
	}
	resp, err := jc.conn.correlatedRequest(jc.Context(), saveMsg, jobStepRPCTimeout)
	if err != nil {
		if isLeaseLostErr(err) {
			jc.entry.markLeaseLost()
			return nil, ErrJobLeaseLost
		}
		return nil, err
	}
	return resp, nil
}

func buildJobStepContext(
	stepName string,
	normalizedRes any,
	hasVal bool,
	customFn func(any) (map[string]any, error),
) (contextVal map[string]any, wrappedResult, hasCustomContext bool, err error) {
	if customFn != nil {
		custom, ctxErr := customFn(normalizedRes)
		if ctxErr != nil {
			return nil, false, true, ctxErr
		}
		if custom == nil {
			return map[string]any{"ok": true}, false, true, nil
		}
		normCtx, _, normErr := normalizeJobJSON(custom, fmt.Sprintf("step %q context", stepName))
		if normErr != nil {
			return nil, false, true, normErr
		}
		m, ok := normCtx.(map[string]any)
		if !ok {
			return nil, false, true, fmt.Errorf("ctx.Step(%q) Context option must return a JSON object", stepName)
		}
		return m, false, true, nil
	}
	if !hasVal {
		return map[string]any{"ok": true}, true, false, nil
	}
	if m, ok := normalizedRes.(map[string]any); ok {
		return m, false, false, nil
	}
	return map[string]any{"result": normalizedRes}, true, false, nil
}

func buildJobStepRefs(
	stepName string,
	normalizedRes any,
	refsFn func(any) (map[string]string, error),
) (map[string]string, error) {
	if refsFn == nil {
		return nil, nil
	}
	rawRefs, err := refsFn(normalizedRes)
	if err != nil || rawRefs == nil {
		return nil, err
	}
	refsVal := make(map[string]string, len(rawRefs))
	for k, v := range rawRefs {
		trimmedKey := strings.TrimSpace(k)
		if trimmedKey == "" {
			continue
		}
		lowerKey := strings.ToLower(trimmedKey)
		if strings.HasPrefix(lowerKey, "threadify.") || strings.HasPrefix(lowerKey, "linkedthread:") {
			return nil, fmt.Errorf("ctx.Step(%q) Refs cannot set reserved ref %q", stepName, trimmedKey)
		}
		refsVal[trimmedKey] = v
	}
	return refsVal, nil
}

// StepAs is a generic typed wrapper around TriggeredStepContext.Step that unmarshals the
// checkpointed JSON result back into type T on both fresh runs and replays.
func StepAs[T any](jc *TriggeredStepContext, name string, fn func(context.Context) (T, error), opts ...CheckpointOptions) (T, error) {
	var zero T
	if fn == nil {
		return zero, fmt.Errorf("ctx.Step(%q) requires a non-nil callback", strings.TrimSpace(name))
	}
	res, err := jc.Step(name, func(ctx context.Context) (any, error) {
		return fn(ctx)
	}, opts...)
	if err != nil {
		return zero, err
	}
	if res == nil {
		return zero, nil
	}
	raw, err := json.Marshal(res)
	if err != nil {
		return zero, err
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return zero, err
	}
	return out, nil
}

type appJobRunEntry struct {
	runID      string
	leaseToken string
	jobName    string
	leaseLost  atomic.Bool
	cancel     context.CancelFunc
	done       chan struct{}
}

func (e *appJobRunEntry) isLeaseLost() bool {
	return e.leaseLost.Load()
}

func (e *appJobRunEntry) markLeaseLost() {
	e.leaseLost.Store(true)
	if e.cancel != nil {
		e.cancel()
	}
}

type appJobRunner struct {
	conn *Connection

	mu          sync.Mutex
	jobs        map[string]*compiledJob
	concurrency int
	inFlight    map[string]*appJobRunEntry
	draining    bool
}

func newAppJobRunner(conn *Connection) *appJobRunner {
	return &appJobRunner{
		conn:        conn,
		jobs:        make(map[string]*compiledJob),
		concurrency: defaultStepConcurrency,
		inFlight:    make(map[string]*appJobRunEntry),
	}
}

func (r *appJobRunner) hasJobs() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.jobs) > 0
}

func (r *appJobRunner) register(ctx context.Context, jobs []TriggeredStep, concurrency int) ([]string, error) {
	concurrency, err := normalizeStepConcurrency(concurrency)
	if err != nil {
		return nil, err
	}

	localMap, specs, err := buildAppJobSpecs(jobs)
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	r.concurrency = concurrency
	r.jobs = localMap
	r.mu.Unlock()

	if len(specs) == 0 {
		return nil, nil
	}

	resp, err := r.sendRegisterJobs(ctx, specs, concurrency)
	if err != nil {
		r.mu.Lock()
		r.jobs = make(map[string]*compiledJob)
		r.mu.Unlock()
		return nil, err
	}

	return extractRegisteredJobNames(resp), nil
}

func normalizeStepConcurrency(concurrency int) (int, error) {
	if concurrency == 0 {
		concurrency = defaultStepConcurrency
	}
	if concurrency < minStepConcurrency || concurrency > maxStepConcurrency {
		return 0, fmt.Errorf("stepConcurrency must be between %d and %d", minStepConcurrency, maxStepConcurrency)
	}
	return concurrency, nil
}

func (r *appJobRunner) sendRegisterJobs(ctx context.Context, specs []map[string]any, concurrency int) (map[string]any, error) {
	reqMsg := map[string]any{
		FieldAction:   ActionRegisterJobs,
		"concurrency": concurrency,
		"jobs":        specs,
	}
	if r.conn.serviceName != "" {
		reqMsg[FieldService] = r.conn.serviceName
	}

	timeout := max(r.conn.requestTimeout, 10*time.Second)
	return r.conn.correlatedRequest(ctx, reqMsg, timeout)
}

func extractRegisteredJobNames(resp map[string]any) []string {
	rawNames := asSlice(resp["jobs"])
	names := make([]string, 0, len(rawNames))
	for _, n := range rawNames {
		if s, ok := n.(string); ok {
			names = append(names, s)
		}
	}
	return names
}

func validateAppJobOptions(jobs []TriggeredStep, concurrency int) error {
	if concurrency < minStepConcurrency || concurrency > maxStepConcurrency {
		return fmt.Errorf("stepConcurrency must be between %d and %d", minStepConcurrency, maxStepConcurrency)
	}
	_, _, err := buildAppJobSpecs(jobs)
	return err
}

func buildAppJobSpecs(jobs []TriggeredStep) (byName map[string]*compiledJob, specs []map[string]any, err error) {
	byName = make(map[string]*compiledJob, len(jobs))
	specs = make([]map[string]any, 0, len(jobs))
	for i := range jobs {
		def, compileErr := compileJob(&jobs[i])
		if compileErr != nil {
			return nil, nil, compileErr
		}
		if _, dup := byName[def.name]; dup {
			return nil, nil, fmt.Errorf("duplicate step name %q passed to Connect()", def.name)
		}
		byName[def.name] = def
		specs = append(specs, serializeAppJobSpec(def))
	}
	return byName, specs, nil
}

func serializeAppJobSpec(def *compiledJob) map[string]any {
	spec := map[string]any{FieldName: def.name}
	if def.description != "" {
		spec["description"] = def.description
	}
	if def.version != "" {
		spec["version"] = def.version
	}
	if def.inputSchema != nil {
		spec["inputSchema"] = def.inputSchema
	}
	if def.timeoutMs > 0 {
		spec["timeoutMs"] = def.timeoutMs
	}
	if def.retryAttempts > 0 {
		spec["retryAttempts"] = def.retryAttempts
	}
	if def.retryBackoffMs > 0 {
		spec["retryBackoffMs"] = def.retryBackoffMs
	}
	return spec
}

func (r *appJobRunner) handleJobRun(msg map[string]any) {
	runID := asString(msg[fieldRunID])
	leaseToken := asString(msg[fieldLeaseToken])
	jobName := asString(msg["job"])
	if runID == "" || leaseToken == "" || jobName == "" {
		return
	}

	r.mu.Lock()
	if r.draining {
		r.mu.Unlock()
		go r.sendRelease(runID, leaseToken, "worker shutting down")
		return
	}
	def := r.jobs[jobName]
	if def == nil {
		r.mu.Unlock()
		go r.sendFail(runID, leaseToken, fmt.Sprintf("Worker does not have step %q registered", jobName), true)
		return
	}
	if len(r.inFlight) >= r.concurrency {
		r.mu.Unlock()
		go r.sendRelease(runID, leaseToken, "worker at concurrency limit")
		return
	}

	runCtx, cancel := context.WithCancel(context.Background())
	entry := &appJobRunEntry{
		runID:      runID,
		leaseToken: leaseToken,
		jobName:    jobName,
		cancel:     cancel,
		done:       make(chan struct{}),
	}
	r.inFlight[runID] = entry
	r.mu.Unlock()

	hbMs := asInt(msg["heartbeatIntervalMs"])
	if hbMs <= 0 {
		hbMs = defaultJobHeartbeatMs
	}
	go r.runEntry(runCtx, cancel, def, msg, entry, time.Duration(hbMs)*time.Millisecond)
}

func (r *appJobRunner) runEntry(
	runCtx context.Context,
	cancel context.CancelFunc,
	def *compiledJob,
	msg map[string]any,
	entry *appJobRunEntry,
	hbInterval time.Duration,
) {
	defer func() {
		cancel()
		r.mu.Lock()
		delete(r.inFlight, entry.runID)
		r.mu.Unlock()
		close(entry.done)
	}()

	hbDone := make(chan struct{})
	go r.runHeartbeatLoop(runCtx, entry, hbInterval, hbDone)

	r.executeRun(runCtx, def, msg, entry)
	cancel()
	<-hbDone
}

func (r *appJobRunner) runHeartbeatLoop(
	runCtx context.Context,
	entry *appJobRunEntry,
	interval time.Duration,
	done chan struct{},
) {
	defer close(done)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-runCtx.Done():
			return
		case <-r.conn.stopCh:
			return
		case <-ticker.C:
			if entry.isLeaseLost() || !r.conn.IsConnected() {
				return
			}
			_, err := r.conn.correlatedRequest(runCtx, map[string]any{
				FieldAction:     ActionJobHeartbeat,
				fieldRunID:      entry.runID,
				fieldLeaseToken: entry.leaseToken,
			}, jobHeartbeatRPCTimeout)
			if err != nil && isLeaseLostErr(err) {
				entry.markLeaseLost()
				return
			}
		}
	}
}

func (r *appJobRunner) buildTriggeredStepContext(runCtx context.Context, def *compiledJob, msg map[string]any, entry *appJobRunEntry) *TriggeredStepContext {
	attempt := asInt(msg["attempt"])
	if attempt <= 0 {
		attempt = 1
	}
	version := def.version
	if v, ok := msg["version"]; ok && v != nil {
		if s := fmt.Sprint(v); s != "" {
			version = s
		}
	}

	return &TriggeredStepContext{
		scope:   newStepContext(runCtx, false),
		stepSeq: -1, // Slot 0 is the registered step. Child checkpoints start at 1.
		RunID:   entry.runID,
		Run: JobRunMeta{
			ID:      entry.runID,
			Attempt: attempt,
			Version: version,
		},
		Input:      deepCloneMap(asMap(msg["input"])),
		Trigger:    decodeJobTrigger(asMap(msg["trigger"])),
		Thread:     decodeJobThreadSnapshot(asMap(msg["thread"])),
		ctx:        runCtx,
		conn:       r.conn,
		leaseToken: entry.leaseToken,
		entry:      entry,
	}
}

func runTriggeredStep(def *compiledJob, jc *TriggeredStepContext) (any, error) {
	value, err := invokeAppJobRun(def.run, jc)
	jc.scope.finish(err != nil)
	if err != nil {
		return nil, err
	}
	if jc.scope.err != nil {
		return nil, NonRetryable(jc.scope.err)
	}
	msg := asString(jc.scope.metadata[FieldMessage])
	switch jc.scope.status {
	case StatusFailed:
		return nil, NewNonRetryableError(firstNonEmpty(msg, "Step failed"))
	case StatusError:
		return nil, errors.New(firstNonEmpty(msg, "Operation errored"))
	}
	return value, nil
}

func triggeredStepContextFields(scope *StepContext) map[string]any {
	fields := map[string]any{}
	for k, v := range scope.context {
		fields[k] = v
	}
	for k, v := range scope.metadata {
		fields[k] = v
	}
	return fields
}

func (r *appJobRunner) executeRun(runCtx context.Context, def *compiledJob, msg map[string]any, entry *appJobRunEntry) {
	jc := r.buildTriggeredStepContext(runCtx, def, msg, entry)
	// The named step is the first checkpoint, so a lost completion reply
	// can be retried without executing the callback again.
	output, runErr := jc.Step(def.name, func(context.Context) (any, error) {
		return runTriggeredStep(def, jc)
	}, CheckpointOptions{
		Context: func(any) (map[string]any, error) {
			return triggeredStepContextFields(jc.scope), nil
		},
		PrivateKeys: jc.scope.privateKeyList(),
	})
	if runErr != nil {
		if entry.isLeaseLost() || isLeaseLostErr(runErr) {
			entry.markLeaseLost()
			return
		}
		r.sendFail(entry.runID, entry.leaseToken, runErr.Error(), !IsNonRetryableError(runErr))
		return
	}
	if entry.isLeaseLost() {
		return
	}

	norm, hasVal, err := normalizeJobJSON(output, "job result")
	if err != nil {
		r.sendFail(entry.runID, entry.leaseToken, err.Error(), !IsNonRetryableError(err))
		return
	}

	completeMsg := map[string]any{
		FieldAction:     ActionJobComplete,
		fieldRunID:      entry.runID,
		fieldLeaseToken: entry.leaseToken,
	}
	if hasVal {
		completeMsg["result"] = norm
	}

	if _, err := r.conn.correlatedRequest(runCtx, completeMsg, jobCompleteRPCTimeout); err != nil {
		if entry.isLeaseLost() || isLeaseLostErr(err) {
			entry.markLeaseLost()
			return
		}
		r.conn.logger.Warn("app job complete failed", fieldRunID, entry.runID, "error", err)
	}
}

func invokeAppJobRun(fn func(*TriggeredStepContext) (any, error), jc *TriggeredStepContext) (out any, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			if recErr, ok := rec.(error); ok {
				err = fmt.Errorf("job panic: %w", recErr)
			} else {
				err = fmt.Errorf("job panic: %v", rec)
			}
		}
	}()
	return fn(jc)
}

func (r *appJobRunner) sendFail(runID, leaseToken, errMsg string, retryable bool) {
	if !r.conn.IsConnected() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), jobFailRPCTimeout)
	defer cancel()
	_, _ = r.conn.correlatedRequest(ctx, map[string]any{
		FieldAction:     ActionJobFail,
		fieldRunID:      runID,
		fieldLeaseToken: leaseToken,
		"error":         errMsg,
		"retryable":     retryable,
	}, jobFailRPCTimeout)
}

func (r *appJobRunner) sendRelease(runID, leaseToken, reason string) {
	if !r.conn.IsConnected() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), jobReleaseRPCTimeout)
	defer cancel()
	_, _ = r.conn.correlatedRequest(ctx, map[string]any{
		FieldAction:     ActionJobRelease,
		fieldRunID:      runID,
		fieldLeaseToken: leaseToken,
		FieldReason:     reason,
	}, jobReleaseRPCTimeout)
}

// drain stops accepting new runs, waits up to ctx for in-flight runs to finish,
// and releases any still-running jobs so another worker can resume them without
// burning an attempt.
func (r *appJobRunner) drain(ctx context.Context) {
	r.mu.Lock()
	r.draining = true
	pending := make([]*appJobRunEntry, 0, len(r.inFlight))
	for _, entry := range r.inFlight {
		pending = append(pending, entry)
	}
	r.mu.Unlock()

	if len(pending) == 0 {
		return
	}

	allDone := make(chan struct{})
	go func() {
		for _, entry := range pending {
			<-entry.done
		}
		close(allDone)
	}()

	select {
	case <-allDone:
		return
	case <-ctx.Done():
	case <-r.conn.stopCh:
		return
	}

	r.mu.Lock()
	remaining := make([]*appJobRunEntry, 0, len(r.inFlight))
	for _, entry := range r.inFlight {
		remaining = append(remaining, entry)
	}
	r.mu.Unlock()

	var wg sync.WaitGroup
	for _, entry := range remaining {
		entry.markLeaseLost()
		wg.Add(1)
		go func(e *appJobRunEntry) {
			defer wg.Done()
			r.sendRelease(e.runID, e.leaseToken, "worker shutting down")
		}(entry)
	}
	wg.Wait()
}

func isLeaseLostErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrJobLeaseLost) {
		return true
	}
	var reqErr *RequestError
	if errors.As(err, &reqErr) {
		if reqErr.Code == jobLeaseLostErrorCode {
			return true
		}
		if reqErr.Response != nil && asString(reqErr.Response[FieldCode]) == jobLeaseLostErrorCode {
			return true
		}
	}
	return false
}

func normalizeJobJSON(val any, label string) (normalized any, hasValue bool, err error) {
	if val == nil {
		return nil, false, nil
	}
	raw, err := json.Marshal(val)
	if err != nil {
		return nil, false, NewNonRetryableError(fmt.Sprintf("%s must be plain JSON: %v", label, err))
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, false, NewNonRetryableError(fmt.Sprintf("%s must be plain JSON: %v", label, err))
	}
	return out, true, nil
}

func deepCloneMap(src map[string]any) map[string]any {
	if len(src) == 0 {
		return map[string]any{}
	}
	raw, err := json.Marshal(src)
	if err != nil {
		return map[string]any{}
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil || out == nil {
		return map[string]any{}
	}
	return out
}

func decodeJobTrigger(src map[string]any) JobTriggerInfo {
	if len(src) == 0 {
		return JobTriggerInfo{}
	}
	raw, err := json.Marshal(src)
	if err != nil {
		return JobTriggerInfo{}
	}
	var out JobTriggerInfo
	_ = json.Unmarshal(raw, &out)
	return out
}

func decodeJobThreadSnapshot(src map[string]any) *JobThreadSnapshot {
	snap := &JobThreadSnapshot{
		Refs:  map[string]string{},
		Tags:  []string{},
		Steps: []JobSnapshotStep{},
	}
	if len(src) == 0 {
		return snap
	}
	raw, err := json.Marshal(src)
	if err != nil {
		return snap
	}
	_ = json.Unmarshal(raw, snap)
	if snap.Refs == nil {
		snap.Refs = map[string]string{}
	}
	if snap.Tags == nil {
		snap.Tags = []string{}
	}
	if snap.Steps == nil {
		snap.Steps = []JobSnapshotStep{}
	}
	if strings.TrimSpace(snap.ParentID) == "" {
		if parent, ok := snap.Refs["linkedThread:parent"]; ok && strings.TrimSpace(parent) != "" {
			snap.ParentID = strings.TrimSpace(parent)
		}
	}
	return snap
}

func asInt(v any) int {
	switch n := v.(type) {
	case int:
		return n
	case int32:
		return int(n)
	case int64:
		return int(n)
	case float64:
		return int(n)
	case float32:
		return int(n)
	case json.Number:
		i, _ := n.Int64()
		return int(i)
	default:
		return 0
	}
}
