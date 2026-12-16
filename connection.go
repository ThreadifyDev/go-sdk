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
	sourceExecution   = "execution"
	sourceStep        = "step"
	sourceValidation  = "validation"
	sourceRule        = "rule"
	sourceThread      = "thread"
	eventRulePassed   = "rule.passed"
	eventRuleViolated = "rule.violated"
	eventStepSuccess  = "step.success"
	eventStepFailed   = "step.failed"
)

type NotificationHandler func(*Notification)

type Connection struct {
	transport      transport
	apiKey         string
	serviceName    string
	graphqlURL     string
	debug          bool
	logger         Logger
	maxInFlight    int
	requestTimeout time.Duration

	mu          sync.Mutex
	isConnected bool

	threads      sync.Map
	threadsByKey sync.Map // Only keys resolved by this team, excluding cross-team joins.

	notificationHandlers sync.Map

	activeSubscriptions sync.Map

	processedNotifications sync.Map

	dataRetriever     *DataRetriever
	dataRetrieverOnce sync.Once

	pendingRequests sync.Map
	recvCh          chan map[string]any
	stopOnce        sync.Once
	stopCh          chan struct{}

	heartbeatStop chan struct{}
	heartbeatOnce sync.Once

	// inFlight counts operations awaiting an Engine reply; Close drains them.
	inFlight atomic.Int64

	jobRunner *appJobRunner
}

func newConnection(tr transport, apiKey, serviceName string, opts *ConnectOptions) *Connection {
	c := &Connection{
		transport:      tr,
		apiKey:         apiKey,
		serviceName:    serviceName,
		graphqlURL:     opts.graphqlURL,
		debug:          opts.Debug,
		logger:         opts.Logger,
		maxInFlight:    opts.MaxInFlight,
		requestTimeout: opts.RequestTimeout,
		isConnected:    true,
		recvCh:         make(chan map[string]any, 256),
		stopCh:         make(chan struct{}),
		heartbeatStop:  make(chan struct{}),
	}
	c.jobRunner = newAppJobRunner(c)
	go c.readLoop()
	go c.heartbeatLoop()
	return c
}

func (c *Connection) readLoop() {
	defer func() {
		c.mu.Lock()
		c.isConnected = false
		c.mu.Unlock()
		c.stopOnce.Do(func() { close(c.stopCh) })
		c.heartbeatOnce.Do(func() { close(c.heartbeatStop) })
	}()

	for {
		select {
		case <-c.stopCh:
			return
		default:
		}

		msg, err := c.transport.Recv()
		if err != nil {
			c.logger.Error("readLoop recv error", "error", err)
			return
		}

		c.dispatchIncoming(msg)
	}
}

func (c *Connection) dispatchIncoming(msg map[string]any) {
	action := asString(msg[FieldAction])

	switch action {
	case ActionNotification:
		c.handleNotification(asMap(msg[ActionNotification]), asString(msg[FieldAckToken]))
	case ActionNotificationBatch:
		for _, n := range asSlice(msg["notifications"]) {
			if nd, ok := n.(map[string]any); ok {
				c.handleNotification(nd, "")
			}
		}
	case ActionJobRun:
		if c.jobRunner != nil && c.jobRunner.hasJobs() {
			c.jobRunner.handleJobRun(msg)
			return
		}
		c.enqueueRecv(action, msg)
	default:
		if id := asString(msg["requestId"]); id != "" {
			c.deliverPending(id, msg)
			return
		}
		c.enqueueRecv(action, msg)
	}
}

func (c *Connection) deliverPending(id string, msg map[string]any) {
	if pending, ok := c.pendingRequests.Load(id); ok {
		select {
		case pending.(chan map[string]any) <- msg:
		default:
		}
	}
}

func (c *Connection) enqueueRecv(action string, msg map[string]any) {
	select {
	case c.recvCh <- msg:
	default:
		c.logger.Debug("recvCh full, dropping message", "action", action)
	}
}

func (c *Connection) waitResponse(ctx context.Context, match func(map[string]any) bool) (map[string]any, error) {
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.stopCh:
			return nil, fmt.Errorf("threadify connection closed; operation outcome may be unknown")
		case msg, ok := <-c.recvCh:
			if !ok {
				return nil, fmt.Errorf("connection closed")
			}
			if match(msg) {
				return msg, nil
			}
			// Not our message, put it back for other waiters.
			select {
			case c.recvCh <- msg:
			default:
			}
		}
	}
}

func (c *Connection) send(ctx context.Context, msg map[string]any) error {
	requestCtx, cancel, err := boundedContext(ctx, c.requestTimeout)
	if err != nil {
		return err
	}
	defer cancel()
	return c.sendWithContext(requestCtx, msg)
}

func (c *Connection) sendWithContext(ctx context.Context, msg map[string]any) error {
	if err := validateContext(ctx); err != nil {
		return err
	}

	c.mu.Lock()
	connected := c.isConnected
	c.mu.Unlock()

	if !connected {
		return fmt.Errorf("threadify is not connected")
	}
	if sender, ok := c.transport.(interface {
		SendContext(context.Context, map[string]any) error
	}); ok {
		return sender.SendContext(ctx, msg)
	}
	return c.transport.Send(msg)
}

func (c *Connection) request(ctx context.Context, msg map[string]any, match func(map[string]any) bool) (map[string]any, error) {
	requestCtx, cancel, err := boundedContext(ctx, c.requestTimeout)
	if err != nil {
		return nil, err
	}
	defer cancel()

	done := c.beginRequest()
	defer done()
	if err := c.sendWithContext(requestCtx, msg); err != nil {
		return nil, err
	}
	return c.waitResponse(requestCtx, match)
}

func (c *Connection) IsConnected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.isConnected
}

// Start creates a thread using the legacy creation API.
//
// Deprecated: use Thread with a stable application threadKey to create or resume.
func (c *Connection) Start(ctx context.Context, label string, args ...StartOption) (*ThreadInstance, error) {
	if !c.IsConnected() {
		return nil, fmt.Errorf("not connected. Call Connect() first")
	}

	cfg := startConfig{}
	for _, opt := range args {
		opt(&cfg)
	}

	msg := c.buildStartMessage(label, &cfg)

	resp, err := c.request(ctx, msg, func(m map[string]any) bool {
		return asString(m[FieldAction]) == ActionStartThread
	})
	if err != nil {
		return nil, fmt.Errorf("start thread: %w", err)
	}

	if asString(resp[FieldStatus]) != StatusSuccess {
		return nil, fmt.Errorf("%s", firstNonEmpty(asString(resp[FieldMessage]), "failed to start thread"))
	}

	threadID := asString(resp[FieldThreadID])
	thread := newThreadInstance(c, threadID, cfg.rulebookName, "", asString(resp[FieldAccessLevel]), mapStringValues(cfg.refs))
	thread.Tags = cfg.tags
	thread.RulebookName = cfg.rulebookName
	// Trace-only exporter resolutions may resume an existing rulebook-bound thread.
	// Preserve the Engine's stored metadata even when no rulebook was supplied.
	applyThreadMetadata(thread, resp)
	c.threads.Store(threadID, thread)
	c.logger.Debug("Thread started", "threadID", threadID)
	return thread, nil
}

func (c *Connection) buildStartMessage(label string, cfg *startConfig) map[string]any {
	refs := make(map[string]any, len(cfg.refs)+2)
	for k, v := range cfg.refs {
		refs[k] = v
	}

	effectiveService := firstNonEmpty(cfg.serviceName, c.serviceName)
	refs[FieldService] = effectiveService
	if label != "" {
		refs["label"] = label
	}

	msg := map[string]any{
		FieldAction: ActionStartThread,
		FieldRefs:   refs,
	}

	if cfg.rulebookName != "" {
		msg[FieldRulebookName] = cfg.rulebookName
		switch {
		case cfg.role != "":
			msg[FieldRole] = cfg.role
		case effectiveService != "":
			msg[FieldRole] = strings.TrimSuffix(effectiveService, "-service")
		default:
			msg[FieldRole] = FieldRoleParticipant
		}
	}

	if len(cfg.tags) > 0 {
		msg[FieldTags] = cfg.tags
	}

	return msg
}

type startConfig struct {
	rulebookName string
	serviceName  string
	role         string
	refs         map[string]any
	tags         []string
}

type StartOption func(*startConfig)

func WithRulebook(name string) StartOption {
	return func(c *startConfig) { c.rulebookName = name }
}

func WithService(name string) StartOption {
	return func(c *startConfig) { c.serviceName = name }
}

func WithRole(role string) StartOption {
	return func(c *startConfig) { c.role = role }
}

func WithRefs(refs map[string]any) StartOption {
	return func(c *startConfig) { c.refs = refs }
}

// WithTags sets immutable tags on the thread at creation time.
// Tags cannot be changed or removed after the thread is started.
func WithTags(tags ...string) StartOption {
	return func(c *startConfig) { c.tags = tags }
}

type JoinOption func(*joinConfig)

type joinConfig struct {
	token    string
	threadID string
	role     string
}

// WithJoinToken joins a thread using an invite token created by InviteParty.
// This is the standard way to join a thread across teams and for external parties;
// role and access level are determined by the token.
func WithJoinToken(token string) JoinOption {
	return func(c *joinConfig) {
		c.token = token
	}
}

// WithJoinThreadID joins an existing thread directly by thread ID.
// Direct threadId joins are restricted to services in the same team;
// joining another team's thread without an invite token fails with a
// *RequestError whose Code is ErrCodeInviteRequired.
func WithJoinThreadID(threadID string) JoinOption {
	return func(c *joinConfig) {
		c.threadID = threadID
	}
}

func WithJoinRole(role string) JoinOption {
	return func(c *joinConfig) {
		c.role = role
	}
}

// Join attaches this connection to an existing thread.
// Use WithJoinToken (standard across teams and external parties) or
// WithJoinThreadID (same-team services only, optionally with WithJoinRole).
// Cross-team joins by plain thread ID return a *RequestError with Code ErrCodeInviteRequired.
func (c *Connection) Join(ctx context.Context, opts ...JoinOption) (*ThreadInstance, error) {
	if !c.IsConnected() {
		return nil, fmt.Errorf("not connected. Call Connect() first")
	}

	msg, err := c.buildJoinMessage(opts)
	if err != nil {
		return nil, err
	}

	timeout := c.requestTimeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	resp, err := c.correlatedRequest(ctx, msg, timeout)
	if err != nil {
		return nil, formatJoinError(err)
	}

	threadID := asString(resp[FieldThreadID])
	threadRole := asString(resp[FieldRole])
	thread := newThreadInstance(c, threadID, asString(resp[FieldRulebookID]), threadRole, asString(resp[FieldAccessLevel]), mapStringValues(asMap(resp[FieldRefs])))
	applyThreadMetadata(thread, resp)
	if existing, loaded := c.threads.LoadOrStore(threadID, thread); loaded {
		thread.shared = existing.(*ThreadInstance).runtime()
	}
	c.logger.Debug("Joined thread", "threadID", threadID, "role", threadRole)
	return thread, nil
}

func (c *Connection) buildJoinMessage(opts []JoinOption) (map[string]any, error) {
	cfg := &joinConfig{}
	for _, o := range opts {
		o(cfg)
	}

	token := strings.TrimSpace(cfg.token)
	directThreadID := strings.TrimSpace(cfg.threadID)
	if token != "" && directThreadID != "" {
		return nil, fmt.Errorf("cannot combine WithJoinToken and WithJoinThreadID")
	}

	msg := map[string]any{
		FieldAction: ActionJoinThread,
	}

	switch {
	case token != "":
		msg[FieldThreadToken] = token
		c.logger.Debug("Joining thread with token", "token_preview", token[:min(20, len(token))])
	case directThreadID != "":
		msg[FieldThreadID] = directThreadID
		if cfg.role != "" {
			msg[FieldRole] = cfg.role
		}
		c.logger.Debug("Joining thread directly", "threadID", directThreadID, "role", cfg.role)
	default:
		return nil, fmt.Errorf("either WithJoinToken or WithJoinThreadID must be provided")
	}
	return msg, nil
}

func formatJoinError(err error) error {
	var reqErr *RequestError
	if !errors.As(err, &reqErr) || reqErr.Response == nil {
		return fmt.Errorf("join thread: %w", err)
	}
	code := asString(reqErr.Response[FieldCode])
	rawMessage := asString(reqErr.Response[FieldMessage])
	message := firstNonEmpty(rawMessage, "failed to join thread")
	if code == ErrCodeInviteRequired {
		if strings.TrimSpace(rawMessage) == "" {
			message = "Joining another team's thread requires an invite token"
		} else if !strings.Contains(strings.ToLower(rawMessage), "invite") {
			message = rawMessage + " (joining another team's thread requires an invite token)"
		}
	}
	if code == "" {
		code = reqErr.Code
	}
	return &RequestError{
		Code:      code,
		Message:   message,
		RequestID: reqErr.RequestID,
		Response:  reqErr.Response,
		Cause:     reqErr.Cause,
	}
}

// Close closes the connection. Requests already sent get up to
// DefaultCloseTimeout to receive their replies first; use Shutdown to choose
// the limit.
func (c *Connection) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), DefaultCloseTimeout)
	defer cancel()
	return c.Shutdown(ctx)
}

func (c *Connection) closeNow() error {
	return c.closeNowContext(context.Background())
}

func (c *Connection) closeNowContext(ctx context.Context) error {
	c.stopOnce.Do(func() {
		close(c.stopCh)
	})
	c.heartbeatOnce.Do(func() {
		close(c.heartbeatStop)
	})

	c.mu.Lock()
	c.isConnected = false
	c.mu.Unlock()

	if closer, ok := c.transport.(interface{ CloseContext(context.Context) error }); ok {
		return closer.CloseContext(ctx)
	}
	return c.transport.Close()
}

func (c *Connection) Subscribe(ctx context.Context, event, stepName string, handler NotificationHandler) error {
	if handler == nil {
		return fmt.Errorf("handler cannot be nil")
	}

	// Auto-convert empty step name to "global" for thread-level subscriptions
	if stepName == "" {
		stepName = "global"
	}

	event = normalizeEvent(event)
	source, eventType := parseEvent(event)
	eventTypes := buildEventTypes(source, eventType)
	if err := c.sendSubscription(ctx, stepName, eventTypes); err != nil {
		return err
	}

	handlerKey := event + ":" + stepName
	val, _ := c.notificationHandlers.LoadOrStore(handlerKey, &handlerList{})
	hl := val.(*handlerList)
	hl.mu.Lock()
	hl.handlers = append(hl.handlers, handler)
	hl.mu.Unlock()

	return nil
}

func (c *Connection) Unsubscribe(ctx context.Context, event, stepName string) error {
	if stepName == "" {
		stepName = "global"
	}
	handlerKey := normalizeEvent(event) + ":" + stepName

	hasHandlers := false
	c.notificationHandlers.Range(func(key, _ any) bool {
		keyString := key.(string)
		if keyString != handlerKey && strings.HasSuffix(keyString, ":"+stepName) {
			hasHandlers = true
			return false
		}
		return true
	})

	if !hasHandlers {
		if err := c.sendUnsubscription(ctx, stepName); err != nil {
			return err
		}
	}

	c.notificationHandlers.Delete(handlerKey)
	return nil
}

type handlerList struct {
	mu       sync.RWMutex
	handlers []NotificationHandler
}

func (c *Connection) sendSubscription(ctx context.Context, stepName string, eventTypes []string) error {
	if !c.IsConnected() {
		return fmt.Errorf("not connected")
	}

	existing := []string{}
	if val, ok := c.activeSubscriptions.Load(stepName); ok {
		existing = val.([]string)
	}

	merged := mergeUnique(existing, eventTypes)
	if sameElements(existing, merged) {
		return nil
	}

	err := c.send(ctx, map[string]any{
		FieldAction:     ActionSubscribe,
		FieldStepName:   stepName,
		FieldEventTypes: merged,
	})
	if err != nil {
		return err
	}

	c.activeSubscriptions.Store(stepName, merged)
	return nil
}

func (c *Connection) sendUnsubscription(ctx context.Context, stepName string) error {
	if !c.IsConnected() {
		return fmt.Errorf("not connected")
	}

	err := c.send(ctx, map[string]any{
		FieldAction:   ActionUnsubscribe,
		FieldStepName: stepName,
	})
	if err != nil {
		return err
	}

	c.activeSubscriptions.Delete(stepName)
	return nil
}

func (c *Connection) handleNotification(data map[string]any, ackToken string) {
	if data == nil {
		return
	}

	notifID := asString(data[FieldNotificationID])

	// Deduplicate.
	if _, loaded := c.processedNotifications.LoadOrStore(notifID, struct{}{}); loaded {
		c.logger.Debug("Duplicate notification ignored", "notificationID", notifID)
		c.sendAck(notifID, asString(data[FieldThreadID]), ackToken)
		return
	}

	notif := NewNotification(data, c, ackToken)

	// Trigger matching handlers.
	eventPattern := c.getEventPattern(notif)
	c.triggerHandlers(eventPattern, notif)

	// Route to thread-specific handler.
	if val, ok := c.threads.Load(notif.ThreadID); ok {
		thread := val.(*ThreadInstance)
		thread.handleNotification(notif)
	}
}

func (c *Connection) getEventPattern(notif *Notification) string {
	source := notif.Source
	if source == "" {
		source = sourceExecution
	}

	eventType := StatusSuccess
	if notif.NotificationType != "" {
		parts := strings.SplitN(notif.NotificationType, ".", 2)
		if len(parts) == 2 {
			eventType = parts[1]
		}
	}

	sourceMap := map[string]string{
		sourceExecution:  sourceStep,
		sourceValidation: sourceRule,
		sourceThread:     sourceThread,
	}

	sdkSource, ok := sourceMap[source]
	if !ok {
		sdkSource = source
	}

	return sdkSource + "." + eventType
}

func (c *Connection) triggerHandlers(eventPattern string, notif *Notification) {
	stepName := notif.StepName
	rulebookName := notif.RulebookName
	source := strings.SplitN(eventPattern, ".", 2)[0]

	keysToCheck := []string{}

	if rulebookName != "" {
		keysToCheck = append(keysToCheck,
			fmt.Sprintf("%s:%s@%s", eventPattern, rulebookName, stepName),
			fmt.Sprintf("%s:%s", eventPattern, stepName),
			fmt.Sprintf("%s.*:%s", source, stepName),
			fmt.Sprintf("*:%s", stepName),
		)
	} else {
		keysToCheck = append(keysToCheck,
			fmt.Sprintf("%s:%s", eventPattern, stepName),
			fmt.Sprintf("%s.*:%s", source, stepName),
			fmt.Sprintf("*:%s", stepName),
		)
	}

	keysToCheck = append(keysToCheck, eventPattern+":global", source+".*:global", "*:global")
	seen := make(map[string]bool)
	for _, key := range keysToCheck {
		if seen[key] {
			continue
		}
		seen[key] = true
		val, ok := c.notificationHandlers.Load(key)
		if !ok {
			continue
		}
		hl := val.(*handlerList)
		hl.mu.RLock()
		handlers := make([]NotificationHandler, len(hl.handlers))
		copy(handlers, hl.handlers)
		hl.mu.RUnlock()

		for _, h := range handlers {
			func() {
				defer func() {
					if r := recover(); r != nil {
						c.logger.Error("Notification handler panic", "recover", r)
					}
				}()
				h(notif)
			}()
		}
	}
}

func (c *Connection) heartbeatLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-c.heartbeatStop:
			return
		case <-ticker.C:
			c.mu.Lock()
			connected := c.isConnected
			c.mu.Unlock()
			if connected {
				_ = c.send(context.Background(), map[string]any{FieldAction: ActionHeartbeat})
			}
		}
	}
}

func (c *Connection) sendAck(notificationID, threadID, ackToken string) {
	if ackToken == "" {
		c.logger.Warn("Cannot ACK: ackToken is required")
		return
	}

	_ = c.send(context.Background(), map[string]any{
		FieldAction:            ActionAckNotification,
		FieldNotificationAckID: notificationID,
		FieldThreadAckID:       threadID,
		FieldAckToken:          ackToken,
		FieldProcessed:         true,
	})

	c.logger.Debug("ACK sent", "notificationID", notificationID)
}

func (c *Connection) getDataRetriever() (*DataRetriever, error) {
	var initErr error
	c.dataRetrieverOnce.Do(func() {
		if c.graphqlURL == "" {
			initErr = fmt.Errorf("GraphQL URL not configured")
			return
		}
		c.dataRetriever = newDataRetriever(c.graphqlURL, c.apiKey, c.requestTimeout)
	})
	if initErr != nil {
		return nil, initErr
	}
	return c.dataRetriever, nil
}

func (c *Connection) GetThread(ctx context.Context, threadID string) (*ArchivedThread, error) {
	dr, err := c.getDataRetriever()
	if err != nil {
		return nil, err
	}
	return dr.GetThread(ctx, threadID)
}

func (c *Connection) GetThreadsByRef(ctx context.Context, query any, filters ...RefQuery) ([]*ArchivedThread, error) {
	dr, err := c.getDataRetriever()
	if err != nil {
		return nil, err
	}
	return dr.GetThreadsByRef(ctx, query, filters...)
}

func (c *Connection) GetThreadChain(ctx context.Context, rootID string, maxDepth int) ([]*ArchivedThread, error) {
	dr, err := c.getDataRetriever()
	if err != nil {
		return nil, err
	}
	return dr.GetThreadChain(ctx, rootID, maxDepth)
}

// normalizeEvent accepts the rulebook spelling of thread events ("$thread.completed").
func normalizeEvent(event string) string {
	if strings.HasPrefix(event, "$thread.") {
		return event[1:]
	}
	return event
}

func parseEvent(event string) (source, eventType string) {
	// Subscription filters use notification types (step.*, rule.*), not the
	// execution/validation source labels carried by delivered notifications.
	parts := strings.SplitN(event, ".", 2)
	source = "*"
	eventType = "*"
	if len(parts) >= 1 && parts[0] != "" {
		source = parts[0]
	}
	if len(parts) >= 2 && parts[1] != "" {
		eventType = parts[1]
	}
	return source, eventType
}

func buildEventTypes(source, eventType string) []string {
	if source == "*" && eventType == "*" {
		return []string{eventStepSuccess, eventStepFailed, eventRulePassed, eventRuleViolated}
	}
	if source == sourceStep && eventType == "*" {
		return []string{eventStepSuccess, eventStepFailed}
	}
	if source == sourceRule && eventType == "*" {
		return []string{eventRulePassed, eventRuleViolated}
	}
	return []string{source + "." + eventType}
}

func mergeUnique(a, b []string) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	for _, s := range a {
		seen[s] = struct{}{}
	}
	for _, s := range b {
		seen[s] = struct{}{}
	}
	result := make([]string, 0, len(seen))
	for s := range seen {
		result = append(result, s)
	}
	return result
}

func sameElements(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	m := make(map[string]int, len(a))
	for _, s := range a {
		m[s]++
	}
	for _, s := range b {
		m[s]--
		if m[s] < 0 {
			return false
		}
	}
	return true
}

// applyThreadMetadata overlays only fields actually supplied by the Engine.
func applyThreadMetadata(thread *ThreadInstance, response map[string]any) {
	raw, err := json.Marshal(response)
	if err != nil {
		return
	}
	var fields struct {
		ThreadKey       *string           `json:"threadKey"`
		Label           *string           `json:"label"`
		RulebookID      *string           `json:"rulebookId"`
		RulebookName    *string           `json:"rulebookName"`
		RulebookVersion *int              `json:"rulebookVersion"`
		Refs            map[string]string `json:"refs"`
		Tags            []string          `json:"tags"`
	}
	if json.Unmarshal(raw, &fields) != nil {
		return
	}
	if fields.ThreadKey != nil {
		thread.ThreadKey = *fields.ThreadKey
	}
	if fields.Label != nil {
		thread.Label = *fields.Label
	}
	if fields.RulebookID != nil {
		thread.RulebookID = *fields.RulebookID
	}
	if fields.RulebookName != nil {
		thread.RulebookName = *fields.RulebookName
	}
	if fields.RulebookVersion != nil {
		thread.RulebookVersion = *fields.RulebookVersion
	}
	if fields.Refs != nil {
		thread.Refs = fields.Refs
	}
	if fields.Tags != nil {
		thread.Tags = fields.Tags
	}
}
