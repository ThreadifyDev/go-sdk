package threadify

import (
	"context"
	"testing"
	"time"
)

func TestThreadInstance_WaitFor_SuccessNotification(t *testing.T) {
	conn, _ := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	thread := &ThreadInstance{
		ThreadID: "thread-wait-123",
		conn:     conn,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	go func() {
		time.Sleep(50 * time.Millisecond)
		notif := &Notification{
			ThreadID:         "thread-wait-123",
			StepName:         "order_placed",
			StepStatus:       StatusSuccess,
			Source:           "step",
			NotificationType: "step.success",
		}
		thread.handleNotification(notif)
	}()

	notif, err := thread.WaitForNotification(ctx, "order_placed", nil)
	if err != nil {
		t.Fatalf("WaitFor() error: %v", err)
	}

	if notif.StepName != "order_placed" {
		t.Errorf("expected step 'order_placed', got %q", notif.StepName)
	}
}

func TestThreadInstance_End_Statuses(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	tests := []struct {
		name     string
		action   func(ctx context.Context, tr *ThreadInstance) error
		wantStat string
	}{
		{
			"Cancel",
			func(ctx context.Context, tr *ThreadInstance) error {
				_, err := tr.Cancel(ctx, "done")
				return err
			},
			StatusCancelled,
		},
		{
			"Complete",
			func(ctx context.Context, tr *ThreadInstance) error {
				_, err := tr.Complete(ctx, "finished")
				return err
			},
			StatusCompleted,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mt.enqueueResponse(map[string]any{
				"action":       ActionThreadEnd,
				"status":       StatusSuccess,
				"threadStatus": tt.wantStat,
			})

			thread := &ThreadInstance{
				ThreadID: "thread-end-test",
				conn:     conn,
			}

			ctx := context.Background()
			err := tt.action(ctx, thread)
			if err != nil {
				t.Fatalf("%s() error: %v", tt.name, err)
			}

			sent := mt.getSent()
			msg := sent[len(sent)-1]
			if msg["action"] != ActionThreadEnd {
				t.Errorf("expected action 'endThread', got %v", msg["action"])
			}
			if msg["status"] != tt.wantStat {
				t.Errorf("expected status %v, got %v", tt.wantStat, msg["status"])
			}
		})
	}
}

func TestThreadInstance_Cleanup(t *testing.T) {
	conn, _ := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	thread := &ThreadInstance{
		ThreadID: "thread-cleanup-123",
		conn:     conn,
	}

	// Add a pending wait to verify it gets cancelled.
	ch := make(chan *Notification, 1)
	pw := &pendingWait{
		ch:     ch,
		cancel: func() {},
	}
	thread.pendingWaits.Store("some-step", pw)
	conn.threads.Store(thread.ThreadID, thread)

	thread.cleanup()

	// Verify pendingWaits is empty.
	count := 0
	thread.pendingWaits.Range(func(_, _ any) bool {
		count++
		return true
	})
	if count != 0 {
		t.Errorf("expected 0 pending waits, got %d", count)
	}

	// Verify thread is removed from connection.
	_, ok := conn.threads.Load(thread.ThreadID)
	if ok {
		t.Error("expected thread to be removed from connection")
	}
}

func TestThreadInstance_InviteParty_ExpiresAtFormats(t *testing.T) {
	t.Run("numeric float64 unix epoch seconds", func(t *testing.T) {
		conn, mt := newTestConnection(t)
		defer func() { _ = conn.Close() }()

		ts := int64(1796515200)            // 2026-12-06T00:00:00Z
		mt.enqueueResponse(map[string]any{ //nolint:gosec // false positive: test fixture token
			FieldAction:      ActionInviteParty,
			FieldStatus:      StatusSuccess,
			FieldThreadToken: "hdr.pay.sig",
			FieldRole:        "supplier",
			FieldAccessLevel: "participant",
			FieldExpiresAt:   float64(ts),
		})

		thread := &ThreadInstance{ThreadID: "thread-invite-1", conn: conn}
		resp, err := thread.InviteParty(context.Background(), InviteOptions{Role: "supplier", AccessLevel: ForParticipant})
		if err != nil {
			t.Fatalf("InviteParty() error: %v", err)
		}
		want := time.Unix(ts, 0).UTC().Format(time.RFC3339)
		if resp.ExpiresAt != want {
			t.Fatalf("ExpiresAt = %q, want %q", resp.ExpiresAt, want)
		}
		if resp.Token != "hdr.pay.sig" {
			t.Fatalf("Token = %q, want hdr.pay.sig", resp.Token)
		}
	})

	t.Run("string RFC3339 timestamp", func(t *testing.T) {
		conn, mt := newTestConnection(t)
		defer func() { _ = conn.Close() }()

		mt.enqueueResponse(map[string]any{ //nolint:gosec // false positive: test fixture token
			FieldAction:      ActionInviteParty,
			FieldStatus:      StatusSuccess,
			FieldThreadToken: "hdr.pay.sig2",
			FieldRole:        "observer",
			FieldAccessLevel: "observer",
			FieldExpiresAt:   "2026-12-06T00:00:00Z",
		})

		thread := &ThreadInstance{ThreadID: "thread-invite-2", conn: conn}
		resp, err := thread.InviteParty(context.Background(), InviteOptions{Role: "observer", AccessLevel: ForObserver})
		if err != nil {
			t.Fatalf("InviteParty() error: %v", err)
		}
		if resp.ExpiresAt != "2026-12-06T00:00:00Z" {
			t.Fatalf("ExpiresAt = %q, want 2026-12-06T00:00:00Z", resp.ExpiresAt)
		}
	})
}

func TestThreadInstance_WaitForNotification_CompareAndDeletePreservesReplacement(t *testing.T) {
	conn, _ := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	thread := &ThreadInstance{
		ThreadID: "thread-wait-cad",
		conn:     conn,
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()

	errCh := make(chan error, 1)
	go func() {
		_, err := thread.WaitForNotification(ctx1, "order_placed", &WaitOptions{Timeout: time.Second})
		errCh <- err
	}()

	deadline := time.Now().Add(time.Second)
	var firstWait any
	for time.Now().Before(deadline) {
		if v, ok := thread.pendingWaits.Load("order_placed"); ok {
			firstWait = v
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if firstWait == nil {
		t.Fatal("first waiter did not register pendingWait")
	}

	replacement := &pendingWait{
		ch:     make(chan *Notification, 1),
		cancel: func() {},
	}
	thread.pendingWaits.Store("order_placed", replacement)

	cancel1()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected cancelled first waiter to return error")
		}
	case <-time.After(time.Second):
		t.Fatal("first waiter did not exit after cancellation")
	}

	stored, ok := thread.pendingWaits.Load("order_placed")
	if !ok {
		t.Fatal("exiting first waiter deleted replacement pendingWait")
	}
	if stored != replacement {
		t.Fatalf("stored pendingWait = %p, want replacement %p", stored, replacement)
	}

	thread.handleNotification(&Notification{
		ThreadID:   thread.ThreadID,
		StepName:   "order_placed",
		StepStatus: StatusSuccess,
	})
	select {
	case notif := <-replacement.ch:
		if notif.StepName != "order_placed" {
			t.Fatalf("replacement received unexpected step %q", notif.StepName)
		}
	case <-time.After(time.Second):
		t.Fatal("replacement waiter did not receive notification")
	}
}

func TestThreadInstance_AttachRulebook(t *testing.T) {
	conn, mt := newTestConnection(t)
	defer func() { _ = conn.Close() }()

	mt.enqueueResponse(map[string]any{
		"action":          ActionAttachRulebook,
		"status":          StatusSuccess,
		"threadId":        "thread-eu-1",
		"rulebookId":      "rb-gdpr",
		"rulebookName":    "eu-gdpr",
		"rulebookVersion": float64(2),
		"attachedRulebooks": []any{
			map[string]any{
				"rulebookId":          "rb-gdpr",
				"rulebookName":        "eu-gdpr",
				"rulebookVersion":     float64(2),
				"isPrimary":           true,
				"stage":               "midflight",
				"attachedAtStepIndex": float64(1),
				"reason":              "Billing country is DE",
				"attachedAt":          "2026-12-24T00:00:00Z",
			},
		},
	})

	thread := &ThreadInstance{ThreadID: "thread-eu-1", conn: conn}
	res, err := thread.AttachRulebook(context.Background(), "eu-gdpr:2", "Billing country is DE")
	if err != nil {
		t.Fatalf("AttachRulebook() error: %v", err)
	}
	if res.RulebookName != "eu-gdpr" || res.RulebookVersion != 2 {
		t.Fatalf("unexpected AttachRulebook response: %+v", res)
	}
	if thread.RulebookName != "eu-gdpr" || len(thread.AttachedRulebooks) != 1 {
		t.Fatalf("expected thread rulebook state updated, got %q / %d", thread.RulebookName, len(thread.AttachedRulebooks))
	}

	sent := mt.getSent()
	msg := sent[len(sent)-1]
	if msg["action"] != ActionAttachRulebook || msg["rulebookName"] != "eu-gdpr:2" || msg["reason"] != "Billing country is DE" {
		t.Fatalf("unexpected sent payload: %+v", msg)
	}
}
