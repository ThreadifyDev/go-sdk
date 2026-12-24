package threadify

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"
)

type ThreadInstance struct {
	conn            *Connection
	ThreadID        string
	ThreadKey       string
	Label           string
	RulebookName    string
	RulebookVersion int
	shared          *ThreadInstance
	RulebookID      string
	Role            string
	AccessLevel     string
	Refs              map[string]string
	Tags              []string // Tags applied at thread creation (immutable)
	AttachedRulebooks []ThreadRulebookAttachment

	pendingWaits     sync.Map
	invocationGrants sync.Map
}

func (t *ThreadInstance) runtime() *ThreadInstance {
	if t.shared != nil {
		return t.shared
	}
	return t
}

type pendingWait struct {
	ch       chan *Notification
	cancel   context.CancelFunc
	statuses []string
}

func newThreadInstance(conn *Connection, threadID, rulebookID, role, accessLevel string, refs map[string]string) *ThreadInstance {
	return &ThreadInstance{
		conn:        conn,
		ThreadID:    threadID,
		RulebookID:  rulebookID,
		Role:        role,
		AccessLevel: accessLevel,
		Refs:        refs,
	}
}

func (t *ThreadInstance) InviteParty(ctx context.Context, opts InviteOptions) (*InviteResponse, error) {
	if t == nil {
		return nil, fmt.Errorf("ThreadInstance is nil")
	}
	if err := requireNonEmpty("role", opts.Role); err != nil {
		return nil, fmt.Errorf("role is required for InviteParty")
	}

	accessLevel := opts.AccessLevel
	if accessLevel == "" {
		accessLevel = ForExternal
	}
	expiresIn := opts.ExpiresIn
	if expiresIn == "" {
		expiresIn = "24h"
	}

	msg := map[string]any{
		FieldAction:      ActionInviteParty,
		FieldThreadID:    t.ThreadID,
		FieldRole:        opts.Role,
		FieldAccessLevel: accessLevel,
		FieldExpiresIn:   expiresIn,
	}

	resp, err := t.conn.request(ctx, msg, func(m map[string]any) bool {
		return asString(m[FieldAction]) == ActionInviteParty
	})
	if err != nil {
		return nil, fmt.Errorf("invite party: %w", err)
	}

	if asString(resp[FieldStatus]) != StatusSuccess {
		return nil, fmt.Errorf("%s", firstNonEmpty(asString(resp[FieldMessage]), "failed to create invitation token"))
	}

	return &InviteResponse{
		Token:       asString(resp[FieldThreadToken]),
		ThreadID:    t.ThreadID,
		Role:        asString(resp[FieldRole]),
		AccessLevel: asString(resp[FieldAccessLevel]),
		ExpiresAt:   formatExpiresAt(resp[FieldExpiresAt]),
	}, nil
}

func formatExpiresAt(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	if secs, ok := expiresAtUnixSeconds(v); ok {
		return time.Unix(secs, 0).UTC().Format(time.RFC3339)
	}
	return ""
}

func expiresAtUnixSeconds(v any) (int64, bool) {
	switch val := v.(type) {
	case float64:
		return int64(val), val > 0
	case int64:
		return val, val > 0
	case int:
		return int64(val), val > 0
	case json.Number:
		secs, err := val.Int64()
		return secs, err == nil && secs > 0
	default:
		return 0, false
	}
}

func (t *ThreadInstance) WaitForNotification(ctx context.Context, stepName string, opts *WaitOptions) (*Notification, error) {
	if err := t.validateNotificationWait(ctx, stepName); err != nil {
		return nil, err
	}

	timeout, statuses := resolveWaitOptions(opts)
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	ch := make(chan *Notification, 1)

	pw := &pendingWait{
		ch:       ch,
		cancel:   cancel,
		statuses: statuses,
	}
	t.runtime().pendingWaits.Store(stepName, pw)
	defer func() {
		cancel()
		t.runtime().pendingWaits.CompareAndDelete(stepName, pw)
	}()

	select {
	case <-t.conn.stopCh:
		return nil, fmt.Errorf("threadify connection closed while waiting for notification")
	case <-waitCtx.Done():
		return nil, fmt.Errorf("timeout waiting for step: %s (%v)", stepName, timeout)
	case notif := <-ch:
		return notif, nil
	}
}

func (t *ThreadInstance) validateNotificationWait(ctx context.Context, stepName string) error {
	if t == nil {
		return fmt.Errorf("ThreadInstance is nil")
	}
	if err := validateContext(ctx); err != nil {
		return fmt.Errorf("wait for step: %w", err)
	}
	if err := requireNonEmpty("stepName", stepName); err != nil {
		return err
	}
	if t.conn == nil || !t.conn.IsConnected() {
		return fmt.Errorf("threadify connection closed while waiting for notification")
	}
	return nil
}

func resolveWaitOptions(opts *WaitOptions) (timeout time.Duration, statuses []string) {
	timeout = defaultWaitTimeout
	if opts == nil {
		return timeout, nil
	}
	if opts.Timeout > 0 {
		timeout = opts.Timeout
	}
	return timeout, opts.Statuses
}

func (t *ThreadInstance) AddRefs(ctx context.Context, refs map[string]string) error {
	if t == nil {
		return fmt.Errorf("ThreadInstance is nil")
	}
	if len(refs) == 0 {
		return fmt.Errorf("refs must be a non-empty map")
	}

	refsAny := make(map[string]any, len(refs))
	for k, v := range refs {
		refsAny[k] = v
	}

	msg := map[string]any{
		FieldAction:   ActionAddRefs,
		FieldThreadID: t.ThreadID,
		FieldRefs:     refsAny,
	}

	resp, err := t.conn.request(ctx, msg, func(m map[string]any) bool {
		return asString(m[FieldAction]) == ActionAddRefs
	})
	if err != nil {
		return fmt.Errorf("add refs: %w", err)
	}

	if asString(resp[FieldStatus]) != StatusSuccess {
		return fmt.Errorf("%s", firstNonEmpty(asString(resp[FieldMessage]), "failed to add refs"))
	}

	// Update local refs.
	if t.Refs == nil {
		t.Refs = make(map[string]string)
	}
	for k, v := range refs {
		t.Refs[k] = v
	}

	return nil
}

// AttachRulebook attaches a published rulebook ("name", "name:version", or "name@version")
// to an active thread mid-flight. Idempotent if already attached at a compatible version.
func (t *ThreadInstance) AttachRulebook(ctx context.Context, rulebook string, reason ...string) (*AttachRulebookResponse, error) {
	if t == nil {
		return nil, fmt.Errorf("ThreadInstance is nil")
	}
	if err := requireNonEmpty("rulebook", rulebook); err != nil {
		return nil, err
	}
	msg := map[string]any{
		FieldAction:       ActionAttachRulebook,
		FieldThreadID:     t.ThreadID,
		FieldRulebookName: strings.TrimSpace(rulebook),
	}
	if len(reason) > 0 && strings.TrimSpace(reason[0]) != "" {
		msg[FieldReason] = strings.TrimSpace(reason[0])
	}
	resp, err := t.conn.request(ctx, msg, func(m map[string]any) bool {
		return asString(m[FieldAction]) == ActionAttachRulebook
	})
	if err != nil {
		return nil, fmt.Errorf("attach rulebook: %w", err)
	}
	if asString(resp[FieldStatus]) != StatusSuccess {
		return nil, fmt.Errorf("%s", firstNonEmpty(asString(resp[FieldMessage]), "failed to attach rulebook"))
	}
	return t.decodeAttachRulebookResponse(resp), nil
}

func (t *ThreadInstance) decodeAttachRulebookResponse(resp map[string]any) *AttachRulebookResponse {
	var out AttachRulebookResponse
	if raw, err := json.Marshal(resp); err == nil {
		_ = json.Unmarshal(raw, &out)
	}
	if out.ThreadID == "" {
		out.ThreadID = t.ThreadID
	}
	if t.RulebookName == "" && out.RulebookName != "" {
		t.RulebookID = out.RulebookID
		t.RulebookName = out.RulebookName
		t.RulebookVersion = out.RulebookVersion
	}
	if len(out.AttachedRulebooks) > 0 {
		t.AttachedRulebooks = out.AttachedRulebooks
	}
	return &out
}

var uuidRegex = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func (t *ThreadInstance) LinkThread(ctx context.Context, threadID, relationship string) error {
	if t == nil {
		return fmt.Errorf("ThreadInstance is nil")
	}
	if err := requireNonEmpty("threadID", threadID); err != nil {
		return err
	}
	if !uuidRegex.MatchString(strings.ToLower(threadID)) {
		return fmt.Errorf("invalid thread ID format")
	}
	if relationship == "" {
		relationship = "parent"
	}

	refKey := "linkedThread:" + relationship
	return t.AddRefs(ctx, map[string]string{refKey: threadID})
}

// Cancel marks the thread as cancelled (for free-form threads)
func (t *ThreadInstance) Cancel(ctx context.Context, reason ...string) (*ThreadEndResponse, error) {
	if t == nil {
		return nil, fmt.Errorf("ThreadInstance is nil")
	}
	reasonStr := ""
	if len(reason) > 0 {
		reasonStr = reason[0]
	}
	return t.endThread(ctx, StatusCancelled, reasonStr)
}

// Complete marks the thread as completed (for free-form threads)
func (t *ThreadInstance) Complete(ctx context.Context, reason ...string) (*ThreadEndResponse, error) {
	if t == nil {
		return nil, fmt.Errorf("ThreadInstance is nil")
	}
	reasonStr := ""
	if len(reason) > 0 {
		reasonStr = reason[0]
	}
	return t.endThread(ctx, StatusCompleted, reasonStr)
}

func (t *ThreadInstance) endThread(ctx context.Context, status, reason string) (*ThreadEndResponse, error) {
	msg := map[string]any{
		FieldAction:   ActionThreadEnd,
		FieldThreadID: t.ThreadID,
		FieldStatus:   status,
	}
	if reason != "" {
		msg[FieldReason] = reason
	}

	resp, err := t.conn.request(ctx, msg, func(m map[string]any) bool {
		a := asString(m[FieldAction])
		return a == ActionThreadEnd
	})
	if err != nil {
		return nil, fmt.Errorf("end thread: %w", err)
	}

	if asString(resp[FieldStatus]) != StatusSuccess {
		return nil, fmt.Errorf("%s", firstNonEmpty(asString(resp[FieldMessage]), "failed to end thread"))
	}

	// Cleanup.
	t.cleanup()

	endedAt := firstNonEmpty(
		asString(resp[FieldClosedAt]),
		asString(resp[FieldCompletedAt]),
		asString(resp[FieldCancelledAt]),
		time.Now().UTC().Format(time.RFC3339),
	)

	return &ThreadEndResponse{
		ThreadID: t.ThreadID,
		Status:   asString(resp[FieldThreadStatus]),
		EndedAt:  endedAt,
		Message:  asString(resp["message"]),
	}, nil
}

func (t *ThreadInstance) handleNotification(notif *Notification) {
	val, ok := t.runtime().pendingWaits.Load(notif.StepName)
	if !ok {
		return
	}

	pw := val.(*pendingWait)

	// Check status filter.
	if len(pw.statuses) > 0 {
		matched := false
		for _, s := range pw.statuses {
			if s == notif.StepStatus {
				matched = true
				break
			}
		}
		if !matched {
			return
		}
	}

	// Deliver notification.
	select {
	case pw.ch <- notif:
	default:
	}
}

func (t *ThreadInstance) cleanup() {
	t.runtime().pendingWaits.Range(func(key, value any) bool {
		pw := value.(*pendingWait)
		pw.cancel()
		t.runtime().pendingWaits.Delete(key)
		return true
	})
	t.conn.threads.Delete(t.ThreadID)
	if t.ThreadKey != "" {
		t.conn.threadsByKey.CompareAndDelete(t.ThreadKey, t.runtime())
	}
}
