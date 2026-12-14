package threadify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// Launched by the Engine's disposable PostgreSQL/NATS integration fixture.
// Domain scenarios use public APIs. Worker scenarios use the SDK's request and
// delivery machinery because Go does not expose a public job runner yet.
func TestLiveFeatureParity(t *testing.T) {
	base, key := os.Getenv("THREADIFY_ENGINE_URL"), os.Getenv("THREADIFY_TEST_API_KEY")
	if base == "" || key == "" {
		t.Skip("requires the Engine's explicit live feature fixture")
	}
	transport := os.Getenv("THREADIFY_TEST_TRANSPORT")
	if transport != "grpc" && transport != "websocket" {
		t.Fatal("explicit test transport required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()
	suffix, err := uniqueRequestID()
	liveNoError(t, err)
	connect := func(t *testing.T, token, name string) *Connection {
		conn, err := Connect(ctx, base, token, WithTransport(transport), WithServiceName(name), WithRequestTimeout(15*time.Second))
		liveNoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	writer := connect(t, key, "go-parity")
	peer := connect(t, os.Getenv("THREADIFY_TEST_PEER_KEY"), "go-peer")
	cross := connect(t, os.Getenv("THREADIFY_TEST_CROSS_KEY"), "go-cross")
	listener := connect(t, key, "go-listener")
	post := func(t *testing.T, path string, body any) map[string]any {
		t.Helper()
		raw, err := json.Marshal(body)
		liveNoError(t, err)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(raw)) //nolint:gosec // live test fixture URL from env
		liveNoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-API-Key", key)
		response, err := (&http.Client{Timeout: 15 * time.Second}).Do(req) //nolint:gosec // live test fixture URL from env
		liveNoError(t, err)
		defer response.Body.Close()
		var result map[string]any
		liveNoError(t, json.NewDecoder(response.Body).Decode(&result))
		if response.StatusCode != 200 {
			t.Fatalf("%s: HTTP %d: %v", path, response.StatusCode, result)
		}
		return result
	}
	gql := func(t *testing.T, query string, variables map[string]any) map[string]any {
		result := post(t, "/graphql", map[string]any{"query": query, "variables": variables})
		if len(asSlice(result["errors"])) > 0 {
			t.Fatalf("GraphQL: %v", result["errors"])
		}
		return asMap(result["data"])
	}
	publish := func(t *testing.T, name, rules string) {
		source := fmt.Sprintf("const {rulebook,buildRule}=require('@threadify/rules');module.exports=rulebook(%q,[%s]);", name, rules)
		post(t, "/v1/rulebooks/sync", map[string]any{"source": source, "compiled": source, "publish": true})
	}
	run := func(name string, fn func(*testing.T)) {
		if !t.Run(name, fn) {
			t.FailNow()
		}
	}
	book := "go_parity_" + suffix
	publish(t, book, `buildRule('accept',{on:'received',check(){}}),buildRule('reject',{on:'rejected',check(ctx){ctx.violate('expected violation')}}),buildRule('guard',{before:'guarded',check(ctx){if(Number(ctx.step.context.amount)<=0)ctx.deny('positive required')}})`)
	threadKey := "go:" + suffix
	var thread *ThreadInstance
	run("connect_heartbeat_keyed_creation_concurrent_resume", func(t *testing.T) {
		liveRPC(t, writer, "heartbeat", nil)
		thread, err = writer.Thread(ctx, threadKey, ThreadOptions{Label: "Go parity", Rulebook: book + ":1", Refs: map[string]string{"original": "yes"}, Tags: []string{"parity"}})
		liveNoError(t, err)
		liveCheck(t, thread.Refs["original"] == "yes" && thread.RulebookVersion == 1, "creation metadata lost")
		results := make(chan error, 6)
		var workers sync.WaitGroup
		for i := 0; i < 6; i++ {
			workers.Add(1)
			go func() {
				defer workers.Done()
				resumed, err := writer.Thread(ctx, threadKey)
				if err == nil && resumed.ThreadID != thread.ThreadID {
					err = errors.New("resume changed identity")
				}
				results <- err
			}()
		}
		workers.Wait()
		close(results)
		for err := range results {
			liveNoError(t, err)
		}
	})
	run("invitations_same_team_cross_team_joins", func(t *testing.T) {
		joined, err := peer.Join(ctx, WithJoinThreadID(thread.ThreadID), WithJoinRole("peer"))
		liveNoError(t, err)
		liveCheck(t, joined.ThreadID == thread.ThreadID, "same-team identity changed")
		_, err = cross.Join(ctx, WithJoinThreadID(thread.ThreadID))
		liveRejected(t, err, "invite_required")
		invite, err := thread.InviteParty(ctx, InviteOptions{Role: "partner", AccessLevel: ForParticipant, ExpiresIn: "5m"})
		liveNoError(t, err)
		liveCheck(t, invite.Token != "" && invite.ExpiresAt != "", "invitation metadata missing")
		for i := 0; i < 2; i++ {
			joined, err = cross.Join(ctx, WithJoinToken(invite.Token))
			liveNoError(t, err)
			liveCheck(t, joined.ThreadID == thread.ThreadID, "token join identity changed")
		}
		_, err = cross.Join(ctx, WithJoinToken("invalid.invite.token"))
		liveRejected(t, err, "")
	})
	run("grants_validation_exact_waits_timeout_cancellation", func(t *testing.T) {
		_, err := thread.Can(ctx, "guarded", &CanOptions{Context: map[string]any{"amount": 0}})
		liveRejected(t, err, "THREADIFY_PERMISSION_DENIED")
		grant, err := thread.Can(ctx, "guarded", &CanOptions{Context: map[string]any{"amount": 1}})
		liveNoError(t, err)
		liveCheck(t, grant.Decision == "allowed", "grant was not allowed")
		cancelled, err := grant.Cancel(ctx)
		liveNoError(t, err)
		liveCheck(t, cancelled.Decision == "cancelled", "grant cancellation lost")
		_, err = thread.Can(ctx, "guarded", &CanOptions{Context: map[string]any{"amount": 1}})
		liveNoError(t, err)
		report, err := thread.Step("guarded").WithOptions(ReportOptions{WaitFor: true}).RunWithResult(ctx, func(sc *StepContext) error { sc.AddContext(map[string]any{"amount": 1}); return nil })
		liveNoError(t, err)
		liveCheck(t, report.Validation != nil && report.Validation.Decision == "passed", "grant report not validated")
		result, err := thread.Step("received").WithOptions(ReportOptions{WaitFor: true}).RunWithResult(ctx, successfulWork)
		liveNoError(t, err)
		waited, err := thread.WaitFor(ctx, "received", &WaitForOptions{StepID: result.StepID})
		liveNoError(t, err)
		liveCheck(t, waited.Decision == "passed", "exact wait did not pass")
		_, err = thread.Step("rejected").WithOptions(ReportOptions{WaitFor: true}).RunWithResult(ctx, successfulWork)
		liveRejected(t, err, "THREADIFY_VALIDATION_VIOLATED")
		_, err = thread.Step("failed_step").RunWithResult(ctx, func(sc *StepContext) error { sc.Failed("expected failure"); return nil })
		liveNoError(t, err)
		_, err = thread.WaitFor(ctx, "failed_step", nil)
		liveRejected(t, err, "THREADIFY_STEP_FAILED")
		_, err = thread.Step("error_step").RunWithResult(ctx, func(sc *StepContext) error { sc.Error(map[string]any{"reason": "expected error"}); return nil })
		liveNoError(t, err)
		_, err = thread.WaitFor(ctx, "error_step", nil)
		liveRejected(t, err, "THREADIFY_STEP_FAILED")
		_, err = thread.WaitFor(ctx, "missing", &WaitForOptions{Timeout: 150 * time.Millisecond})
		liveRejected(t, err, CodeWaitTimeout)
		waitCtx, abort := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			_, err := thread.WaitFor(waitCtx, "missing", &WaitForOptions{Timeout: 5 * time.Second})
			done <- err
		}()
		time.Sleep(30 * time.Millisecond)
		abort()
		select {
		case err := <-done:
			liveRejected(t, err, "THREADIFY_WAIT_CANCELLED")
		case <-time.After(time.Second):
			t.Fatal("cancelled wait hung")
		}
		liveNoError(t, thread.AddRefs(ctx, map[string]string{"after_cancel": "yes"}))
	})
	payload := map[string]any{"number": float64(42), "bool": false, "nil": nil, "list": []any{float64(1), "two"}}
	run("rich_payload_atomic_records_idempotency_persistence", func(t *testing.T) {
		richKey := "go-rich:" + suffix
		rich, err := writer.Thread(ctx, richKey, ThreadOptions{Label: "Rich", Refs: map[string]string{"origin": "go"}, Tags: []string{"rich"}})
		liveNoError(t, err)
		result, err := rich.Step("rich").RunWithResult(ctx, func(sc *StepContext) error {
			sc.IdempotencyKey("rich-once")
			sc.AddContext(map[string]any{"number": 42, "text": "é漢字"})
			sc.SubStep("child", payload)
			sc.Success(map[string]any{"nested": payload})
			return nil
		})
		liveNoError(t, err)
		duplicate, err := rich.Step("rich").RunWithResult(ctx, func(sc *StepContext) error { sc.IdempotencyKey("rich-once"); return nil })
		liveCheck(t, IsDuplicateError(err) && duplicate != nil && duplicate.Duplicate, "duplicate did not retain SDK result/error semantics")
		query := `query($id:ID!){thread(id:$id){id label refs tags steps{stepName latestStepID latestContext history{status context metadata} subSteps{name status payload recordedAt}}}}`
		stored := liveUntil(t, func() map[string]any { return asMap(gql(t, query, map[string]any{"id": rich.ThreadID})["thread"]) }, func(value map[string]any) bool {
			for _, s := range asSlice(value["steps"]) {
				if asString(asMap(s)["stepName"]) == "rich" && len(asSlice(asMap(s)["subSteps"])) > 0 {
					return true
				}
			}
			return false
		}, "persisted rich event")
		var step map[string]any
		for _, s := range asSlice(stored["steps"]) {
			if asString(asMap(s)["stepName"]) == "rich" {
				step = asMap(s)
			}
		}
		liveCheck(t, asString(step["latestStepID"]) == result.StepID, "persisted event identity changed")
		var savedPayload map[string]any
		liveNoError(t, json.Unmarshal([]byte(asString(asMap(asSlice(step["subSteps"])[0])["payload"])), &savedPayload))
		liveCheck(t, reflect.DeepEqual(savedPayload, payload), "dynamic substep values changed")
		history := asSlice(step["history"])
		liveCheck(t, len(history) == 1, "duplicate appended another event")
		liveCheck(t, strings.Contains(asString(asMap(history[0])["metadata"]), "nested"), "step metadata missing")
		liveCheck(t, asString(stored["label"]) == "Rich", "label lost")
		archived, err := writer.GetThread(ctx, rich.ThreadID)
		liveNoError(t, err)
		liveCheck(t, archived.ID == rich.ThreadID, "archived read identity changed")
		atomicKey := "go-record:" + suffix
		created := writer.Step(atomicKey, "created").WithOptions(ReportOptions{Thread: &ThreadOptions{Label: "Atomic", Refs: map[string]string{"source": "go"}, Tags: []string{"atomic"}}})
		work := func(sc *StepContext) error {
			sc.AddContext(map[string]any{"amount": 7})
			sc.IdempotencyKey("atomic-once")
			return nil
		}
		atomic, err := created.RunWithResult(ctx, work)
		liveNoError(t, err)
		liveCheck(t, atomic.ThreadID != "" && atomic.StepID != "" && atomic.ThreadKey == atomicKey, "keyed record identity missing")
		duplicate, err = created.RunWithResult(ctx, work)
		liveCheck(t, IsDuplicateError(err) && duplicate != nil && duplicate.Duplicate, "atomic duplicate semantics changed")
		_, err = writer.correlatedRequest(ctx, map[string]any{"action": "recordThreadEvent", "threadId": rich.ThreadID, "threadKey": richKey, "stepName": "invalid"}, time.Second)
		liveRejected(t, err, "")
	})
	run("public_notifications_global_callbacks_ack_unsubscribe", func(t *testing.T) {
		delivered := make(chan *Notification, 32)
		handler := func(n *Notification) {
			select {
			case delivered <- n:
			default:
			}
		}
		liveNoError(t, listener.Subscribe(ctx, "step.success", "notified", handler))
		liveAckResponse(t, listener, "subscribe")
		waitingThread, err := listener.Thread(ctx, threadKey)
		liveNoError(t, err)
		waited := make(chan *Notification, 1)
		waitError := make(chan error, 1)
		go func() {
			n, err := waitingThread.WaitForNotification(ctx, "notified", &WaitOptions{Timeout: 10 * time.Second, Statuses: []string{StatusSuccess}})
			waited <- n
			waitError <- err
		}()
		liveWaitRegistered(t, waitingThread, "notified")
		id, _ := uniqueRequestID()
		result, err := thread.Step("notified").RunWithResult(ctx, func(sc *StepContext) error { sc.IdempotencyKey(id); return nil })
		liveNoError(t, err)
		n := liveNotification(t, delivered)
		liveCheck(t, n.StepID == result.StepID && n.NotificationType == "step.success", "step notification mismatch")
		waitNotification := liveNotification(t, waited)
		liveNoError(t, <-waitError)
		liveCheck(t, waitNotification.StepID == result.StepID, "thread notification wait identity changed")
		liveNoError(t, n.Ack())
		liveAckResponse(t, listener, "ack_notification")
		liveNoError(t, listener.Unsubscribe(ctx, "step.success", "notified"))
		liveAckResponse(t, listener, "unsubscribe")
		id, _ = uniqueRequestID()
		_, err = thread.Step("notified").WithOptions(ReportOptions{WaitFor: true}).RunWithResult(ctx, func(sc *StepContext) error { sc.IdempotencyKey(id); return nil })
		liveNoError(t, err)
		select {
		case <-delivered:
			t.Fatal("unsubscribed notification callback fired")
		case <-time.After(300 * time.Millisecond):
		}
		liveNoError(t, listener.Subscribe(ctx, "step.success", "", handler))
		liveAckResponse(t, listener, "subscribe")
		result, err = thread.Step("global_notified").RunWithResult(ctx, successfulWork)
		liveNoError(t, err)
		n = liveNotification(t, delivered)
		liveCheck(t, n.StepID == result.StepID, "global callback mismatch")
		liveNoError(t, n.Ack())
		liveAckResponse(t, listener, "ack_notification")
		liveNoError(t, listener.Unsubscribe(ctx, "step.success", ""))
		liveAckResponse(t, listener, "unsubscribe")
		liveNoError(t, listener.Subscribe(ctx, "rule.*", "received", handler))
		liveAckResponse(t, listener, "subscribe")
		id, _ = uniqueRequestID()
		result, err = thread.Step("received").WithOptions(ReportOptions{WaitFor: true}).RunWithResult(ctx, func(sc *StepContext) error { sc.IdempotencyKey(id); return nil })
		liveNoError(t, err)
		n = liveNotification(t, delivered)
		liveCheck(t, n.StepID == result.StepID && n.NotificationType == "rule.passed", "rule wildcard notification mismatch")
		liveNoError(t, n.Ack())
		liveAckResponse(t, listener, "ack_notification")
		liveNoError(t, listener.Unsubscribe(ctx, "rule.*", "received"))
		liveAckResponse(t, listener, "unsubscribe")
	})
	run("legacy_refs_links_terminal_states_late_write_rejection", func(t *testing.T) {
		legacy, err := writer.Start(ctx, "Legacy Go")
		liveNoError(t, err)
		liveNoError(t, legacy.AddRefs(ctx, map[string]string{"legacy": "yes"}))
		liveNoError(t, legacy.LinkThread(ctx, thread.ThreadID, "parent"))
		end, err := legacy.Complete(ctx, "done")
		liveNoError(t, err)
		liveCheck(t, end.Status == "completed", "complete status lost")
		_, err = legacy.Step("too_late").RunWithResult(ctx, successfulWork)
		liveRejected(t, err, "")
		cancelled, err := writer.Thread(ctx, "go-cancel:"+suffix)
		liveNoError(t, err)
		end, err = cancelled.Cancel(ctx, "test")
		liveNoError(t, err)
		liveCheck(t, end.Status == "cancelled", "cancel status lost")
		_, err = writer.Thread(ctx, "go-cancel:"+suffix)
		liveRejected(t, err, "")
	})
	run("worker_protocol_checkpoint_fencing_retry_release_disconnect", func(t *testing.T) {
		workerName := "go_worker_" + suffix
		worker := connect(t, key, workerName)
		jobName := "go_job_" + suffix
		spec := map[string]any{"name": jobName, "version": "1", "retryAttempts": 3, "retryBackoffMs": 10, "inputSchema": map[string]any{"type": "object", "properties": map[string]any{"mode": map[string]any{"type": "string"}}, "required": []string{"mode"}}}
		specs := map[string]any{"concurrency": 1, "jobs": []any{spec}}
		liveRPC(t, worker, "register_jobs", specs)
		other := connect(t, key, "other_"+suffix)
		conflict := map[string]any{"name": jobName, "version": "1", "inputSchema": map[string]any{"type": "string"}}
		_, err := other.correlatedRequest(ctx, map[string]any{"action": "register_jobs", "jobs": []any{conflict}}, 15*time.Second)
		liveRejected(t, err, "job_name_conflict")
		modes := []string{"complete", "fail", "release", "retry", "disconnect"}
		rules := make([]string, 0, len(modes))
		for _, mode := range modes {
			rules = append(rules, fmt.Sprintf("buildRule(%q,{on:%q,check(ctx){ctx.triggerStep(%q,{mode:%q})}})", mode, mode, jobName, mode))
		}
		jobBook := "go_jobs_" + suffix
		publish(t, jobBook, strings.Join(rules, ","))
		jobThread, err := writer.Thread(ctx, "go-jobs:"+suffix, ThreadOptions{Rulebook: jobBook + ":1"})
		liveNoError(t, err)
		jobState := func(id string) map[string]any {
			data := gql(t, `query($id:String!){jobRuns(threadId:$id){id kind status output maxAttempts workerService workerVersion attemptCount steps{seq stepName output}}}`, map[string]any{"id": jobThread.ThreadID})
			for _, value := range asSlice(data["jobRuns"]) {
				run := asMap(value)
				if asString(run["id"]) == id {
					return run
				}
			}
			return nil
		}
		for _, mode := range modes {
			_, err = jobThread.Step(mode).WithOptions(ReportOptions{WaitFor: true}).RunWithResult(ctx, successfulWork)
			liveNoError(t, err)
			run := liveNext(t, worker, "job_run", func(value map[string]any) bool { return asString(asMap(value["input"])["mode"]) == mode })
			id, token := asString(run["runId"]), asString(run["leaseToken"])
			_, err = worker.correlatedRequest(ctx, map[string]any{"action": "job_heartbeat", "runId": id, "leaseToken": "00000000-0000-4000-8000-000000000001"}, time.Second)
			liveRejected(t, err, "lease_lost")
			liveRPC(t, worker, "job_heartbeat", map[string]any{"runId": id, "leaseToken": token})
			step := map[string]any{"runId": id, "leaseToken": token, "seq": 1, "stepName": "checkpoint"}
			liveCheck(t, !asBool(liveRPC(t, worker, "job_step_load", step)["hit"]), "fresh checkpoint unexpectedly exists")
			save := map[string]any{"runId": id, "leaseToken": token, "seq": 1, "stepName": "checkpoint", "result": payload, "context": map[string]any{"mode": mode}, "refs": map[string]string{"run": mode}, "privateKeys": []string{}, "hasCustomContext": true}
			liveRPC(t, worker, "job_step_save", save)
			liveCheck(t, reflect.DeepEqual(liveRPC(t, worker, "job_step_load", step)["result"], payload), "saved checkpoint mismatch")
			if mode == "fail" {
				liveRPC(t, worker, "job_fail", map[string]any{"runId": id, "leaseToken": token, "error": "expected terminal failure", "retryable": false})
				liveUntil(t, func() map[string]any { return jobState(id) }, func(v map[string]any) bool { return asString(v["status"]) == "failed" }, "terminal failure")
				continue
			}
			if mode == "release" || mode == "retry" || mode == "disconnect" {
				switch mode {
				case "release":
					liveRPC(t, worker, "job_release", map[string]any{"runId": id, "leaseToken": token, "reason": "release test"})
				case "retry":
					liveRPC(t, worker, "job_fail", map[string]any{"runId": id, "leaseToken": token, "error": "retry me"})
				case "disconnect":
					liveNoError(t, worker.transport.Close())
					worker = connect(t, key, workerName)
					liveRPC(t, worker, "register_jobs", specs)
				}
				replay := liveNext(t, worker, "job_run", func(v map[string]any) bool { return asString(v["runId"]) == id })
				newToken := asString(replay["leaseToken"])
				liveCheck(t, newToken != "" && newToken != token, "lease token reused")
				if mode == "retry" {
					liveCheck(t, replay["attempt"].(float64) > run["attempt"].(float64), "retry did not increment attempt")
				}
				_, err = worker.correlatedRequest(ctx, map[string]any{"action": "job_complete", "runId": id, "leaseToken": token, "result": map[string]any{}}, time.Second)
				liveRejected(t, err, "lease_lost")
				token = newToken
				step["leaseToken"] = token
				liveCheck(t, reflect.DeepEqual(liveRPC(t, worker, "job_step_load", step)["result"], payload), "replayed checkpoint mismatch")
			}
			liveRPC(t, worker, "job_complete", map[string]any{"runId": id, "leaseToken": token, "result": payload})
			stored := liveUntil(t, func() map[string]any { return jobState(id) }, func(v map[string]any) bool { return asString(v["status"]) == "completed" }, "completed job")
			liveCheck(t, reflect.DeepEqual(stored["output"], payload), "completed output missing")
			liveCheck(t, asString(stored["kind"]) == "app" && stored["maxAttempts"] == float64(3), "app job metadata lost")
			liveCheck(t, asString(stored["workerService"]) == workerName && asString(stored["workerVersion"]) == "1", "worker identity lost")
			liveCheck(t, asString(asMap(asSlice(stored["steps"])[0])["stepName"]) == "checkpoint", "checkpoint journal missing")
		}
	})
	run("notification_wait_disconnect_and_acknowledged_close", func(t *testing.T) {
		waitingThread, err := listener.Thread(ctx, threadKey)
		liveNoError(t, err)
		done := make(chan error, 1)
		go func() {
			_, err := waitingThread.WaitForNotification(ctx, "never", &WaitOptions{Timeout: 30 * time.Second})
			done <- err
		}()
		liveWaitRegistered(t, waitingThread, "never")
		liveNoError(t, listener.transport.Close())
		select {
		case err := <-done:
			liveCheck(t, err != nil && strings.Contains(err.Error(), "closed"), "disconnect did not reject notification wait")
		case <-time.After(time.Second):
			t.Fatal("notification wait hung after disconnect")
		}
		started := time.Now()
		liveNoError(t, writer.Close())
		liveCheck(t, time.Since(started) < 2*time.Second, "close acknowledgement lost")
	})
}

func liveNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func liveCheck(t *testing.T, ok bool, message string) {
	t.Helper()
	if !ok {
		t.Fatal(message)
	}
}
func liveRejected(t *testing.T, err error, code string) {
	t.Helper()
	if err == nil {
		t.Fatal("expected rejection")
	}
	if code == "" {
		return
	}
	var detail *RequestError
	if !errors.As(err, &detail) {
		t.Fatalf("expected %s, got %v", code, err)
	}
	actual := detail.Code
	if actual == "THREADIFY_REQUEST_FAILED" {
		actual = asString(detail.Response["code"])
	}
	if actual != code {
		t.Fatalf("expected %s, got %s: %v", code, actual, err)
	}
}
func liveRPC(t *testing.T, conn *Connection, action string, fields map[string]any) map[string]any {
	t.Helper()
	message := map[string]any{"action": action}
	for k, v := range fields {
		message[k] = v
	}
	result, err := conn.correlatedRequest(context.Background(), message, 15*time.Second)
	liveNoError(t, err)
	return result
}
func liveNext(t *testing.T, conn *Connection, action string, predicate func(map[string]any) bool) map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	result, err := conn.waitResponse(ctx, func(msg map[string]any) bool {
		return asString(msg["action"]) == action && (predicate == nil || predicate(msg))
	})
	liveNoError(t, err)
	return result
}
func liveAckResponse(t *testing.T, conn *Connection, action string) {
	t.Helper()
	liveCheck(t, asString(liveNext(t, conn, action, nil)["status"]) == "success", action+" failed")
}
func liveNotification(t *testing.T, notifications <-chan *Notification) *Notification {
	t.Helper()
	select {
	case n := <-notifications:
		return n
	case <-time.After(10 * time.Second):
		t.Fatal("notification missing")
		return nil
	}
}
func liveWaitRegistered(t *testing.T, thread *ThreadInstance, step string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		if _, ok := thread.runtime().pendingWaits.Load(step); ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("notification wait never registered")
		}
		time.Sleep(time.Millisecond)
	}
}
func liveUntil(t *testing.T, read func() map[string]any, predicate func(map[string]any) bool, label string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(12 * time.Second)
	for {
		value := read()
		if predicate(value) {
			return value
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %v", label, value)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
