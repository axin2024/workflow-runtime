package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/axin2024/workflow-runtime/internal/process"
)

func historyDefinition(threshold int64) process.Definition {
	return process.Definition{Start: "receipt", Operations: []string{"reserve"}, Steps: []process.Step{
		{Key: "receipt", Kind: process.Action, Operation: "reserve", Next: "limit", OnFailure: "fault"},
		{Key: "limit", Kind: process.Branch, Condition: &process.AmountCondition{Field: "amount", AtLeast: threshold}, Next: "review", OnFailure: "inspect"},
		{Key: "review", Kind: process.Approval, Role: "buyer", AfterSeconds: 600, Next: "inspect", OnTimeout: "fault", OnFailure: "fault"},
		{Key: "inspect", Kind: process.Branch, Condition: &process.AmountCondition{Field: "reject", AtLeast: 1}, Next: "fault", OnFailure: "done"},
		{Key: "fault", Kind: process.End, Result: "failed"}, {Key: "done", Kind: process.End, Result: "succeeded"},
	}}
}
func waveDefinition(wait string) process.Definition {
	return process.Definition{Start: "register", Operations: []string{"reserve", "ship"}, Steps: []process.Step{
		{Key: "register", Kind: process.Action, Operation: "reserve", Next: wait, OnFailure: "failed"},
		{Key: wait, Kind: process.Signal, SignalKind: "approval", AfterSeconds: 3600, Next: "ship", OnTimeout: "failed"},
		{Key: "ship", Kind: process.Action, Operation: "ship", Next: "done", OnFailure: "failed"},
		{Key: "done", Kind: process.End, Result: "succeeded"}, {Key: "failed", Kind: process.End, Result: "failed"},
	}}
}
func TestMySQLProcessV5TrialsAndWaves(t *testing.T) {
	db, dsn := openTestStore(t)
	ctx := t.Context()
	scope := newTestWorkspace(t, db)
	var received atomic.Int64
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.Add(1)
		fmt.Fprint(w, "ack-"+r.URL.Query().Get("op"))
	}))
	defer receiver.Close()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	send := func(key, name string, run int64) string {
		t.Helper()
		action, err := db.ClaimProcessAction(ctx, scope, key, name, time.Minute)
		check(err)
		if action.Run != run {
			t.Fatalf("unexpected action for %d when expecting %d", action.Run, run)
		}
		resp, err := http.Post(receiver.URL+"?op="+action.Key, "text/plain", nil)
		check(err)
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		check(err)
		_, err = db.ReportProcessAction(ctx, scope, key, name, action.ID, "report-"+action.Key, ProcessActionReport{Epoch: action.Epoch, Outcome: "succeeded", Receipt: string(raw), Evidence: json.RawMessage(`{"receiver":"isolated-http"}`)})
		check(err)
		return string(raw)
	}
	start := func(key, business string, rev int, input string) ProcessRun {
		t.Helper()
		r, err := db.StartProcess(ctx, scope, key, NewProcessRun{Business: business, Revision: rev, Input: json.RawMessage(input)})
		check(err)
		return r
	}
	_, err := db.PublishProcess(ctx, scope, "returns", 0, historyDefinition(300))
	check(err)
	var sampleIDs []int64
	for i := 0; i < 20; i++ {
		bad, amount := 0, 50
		if i < 8 {
			bad = 1
		}
		if i == 3 || i == 5 {
			amount = 250
		}
		r := start("returns", fmt.Sprintf("old-%d", i), 1, fmt.Sprintf(`{"amount":%d,"reject":%d,"contact":"synthetic-private"}`, amount, bad))
		send("returns", "reserve", r.ID)
		if bad == 1 {
			sampleIDs = append(sampleIDs, r.ID)
		}
	}
	_, err = db.PublishProcess(ctx, scope, "returns", 1, historyDefinition(200))
	check(err)
	f := TrialFilter{Process: "returns", Source: 1, Target: 2, Status: "failed", Step: "fault", Redact: []string{"contact"}, Limit: 20}
	before := received.Load()
	sid, err := db.FreezeProcessTrial(ctx, scope, "sample", f)
	check(err)
	trial, err := db.ProcessTrial(ctx, scope, sid)
	check(err)
	if len(trial.Cases) != 8 || trial.Differences != 2 || received.Load() != before {
		t.Fatalf("trial result %d/%d receiver %d", len(trial.Cases), trial.Differences, received.Load()-before)
	}
	for i, c := range trial.Cases {
		if c.Run != sampleIDs[i] || c.Source[0].Receipt == "" || c.Source[0].Receipt != c.Target[0].Receipt || c.Changed != (i == 3 || i == 5) {
			t.Fatalf("unexpected trace %+v", c)
		}
	}
	if _, err = db.ClaimProcessAction(ctx, scope, "returns", "reserve", time.Minute); !errors.Is(err, ErrNotFound) {
		t.Fatalf("trial enqueued external action %v", err)
	}
	var leaked int
	check(db.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM process_trial_samples WHERE set_id=? AND JSON_CONTAINS_PATH(snapshot,'one','$.input.contact')", sid).Scan(&leaked))
	if leaked != 0 {
		t.Fatal("redaction failed")
	}
	later := start("returns", "added-later", 1, `{"amount":40,"reject":1}`)
	send("returns", "reserve", later.ID)
	same, err := db.FreezeProcessTrial(ctx, scope, "sample", f)
	check(err)
	trial, err = db.ProcessTrial(ctx, scope, same)
	check(err)
	if sid != same || len(trial.Cases) != 8 {
		t.Fatal("frozen membership changed")
	}
	_, err = db.ProcessTrial(ctx, newTestWorkspace(t, db), sid)
	if !errors.Is(err, ErrNotFound) {
		t.Fatal("other workspace read frozen facts")
	}
	_, err = db.PublishProcess(ctx, scope, "dispatch", 0, waveDefinition("gate"))
	check(err)
	makeRuns := func(prefix string, n int) ([]int64, map[int64]string) {
		t.Helper()
		var ids []int64
		receipts := map[int64]string{}
		for i := 0; i < n; i++ {
			r := start("dispatch", fmt.Sprintf("%s-%d", prefix, i), 1, `{"old_amount":350}`)
			ids = append(ids, r.ID)
			receipts[r.ID] = send("dispatch", "reserve", r.ID)
		}
		return ids, receipts
	}
	ids, receipts := makeRuns("active", 10)
	next := waveDefinition("release")
	_, err = db.PublishProcess(ctx, scope, "dispatch", 1, next)
	check(err)
	policy := &MigrationPolicy{Timer: "keep_deadline", Required: []string{"amount"}, Variables: map[string]string{"amount": "old_amount"}, Reverse: map[string]string{"release": "gate"}}
	preview := func(key string, ids []int64) ProcessMigration {
		t.Helper()
		b, err := db.PreviewProcessMigration(ctx, scope, key, ProcessMigrationSpec{Process: "dispatch", Source: 1, Target: 2, Runs: ids, Mapping: map[string]string{"gate": "release"}, Policy: policy})
		check(err)
		return b
	}
	b := preview("ten", ids)
	extra, _ := makeRuns("extra", 1)
	wave := func(b ProcessMigration, key, command string, runs []int64) ProcessMigration {
		t.Helper()
		out, err := db.MigrationWave(ctx, scope, b.ID, key, command, runs)
		check(err)
		return out
	}
	if _, err = db.ApplyProcessMigration(ctx, scope, b.ID); !errors.Is(err, ErrProcessConflict) {
		t.Fatal("old interface bypassed waves")
	}
	wave(b, "pilots", "apply", ids[:2])
	signal := func(id int64, key string) SignalReceipt {
		t.Helper()
		r, err := db.ProcessRun(ctx, scope, id)
		check(err)
		out, err := db.SubmitProcessSignal(ctx, scope, id, key, ProcessSignalInput{Event: key, Kind: "approval", Correlation: r.Business, Payload: json.RawMessage(`{"approved":true}`)})
		check(err)
		return out
	}
	one := signal(ids[0], "signed-one")
	two := signal(ids[0], "signed-one")
	if one.ID != two.ID || one.Outcome != "consumed" {
		t.Fatal("boundary signal duplicated")
	}
	newReceipt := send("dispatch", "ship", ids[0])
	if _, err = db.MigrationWave(ctx, scope, b.ID, "unsafe", "reverse", ids[:1]); !errors.Is(err, ErrProcessConflict) {
		t.Fatal("direct restoration after new external effect")
	}
	wave(b, "hold", "pause", nil)
	if _, err = db.MigrationWave(ctx, scope, b.ID, "held", "apply", ids[2:]); !errors.Is(err, ErrProcessConflict) {
		t.Fatal("paused batch advanced")
	}
	wave(b, "proceed", "resume", nil)
	finished := wave(b, "remaining", "apply", ids[2:])
	if finished.WaveState != "done" {
		t.Fatal("batch not complete")
	}
	audit, err := db.ProcessWaveAudit(ctx, scope, b.ID, 0)
	check(err)
	if len(audit.Items) != 10 {
		t.Fatal("new instance slipped into freeze")
	}
	for i, row := range audit.Items {
		if row.Run != ids[i] || row.Deadline == nil || row.State != "migrated" {
			t.Fatalf("missing audit %+v", row)
		}
		found := false
		for _, fact := range row.History {
			if fact.Step == "register" && fact.Receipt == receipts[row.Run] {
				found = true
			}
		}
		if !found {
			t.Fatal("original receipt lost")
		}
	}
	if audit.Items[0].Restoration != "new_external_action" {
		t.Fatalf("missing reason %+v", audit.Items[0])
	}
	unit, err := db.ProcessWaveAudit(ctx, scope, b.ID, ids[0])
	check(err)
	if len(unit.Items) != 1 || len(unit.Requests) < 1 {
		t.Fatal("instance audit missing")
	}
	foundNew := false
	for _, fact := range unit.Items[0].History {
		if fact.Receipt == newReceipt {
			foundNew = true
		}
	}
	if !foundNew {
		t.Fatal("new receipt not linked")
	}
	wave(b, "reverse-safe", "reverse", ids[1:2])
	restored, err := db.ProcessRun(ctx, scope, ids[1])
	check(err)
	if restored.Revision != 1 || restored.Step != "gate" || strings.Contains(string(restored.Input), `"amount"`) || !processTestWait(t, db, restored).Deadline.Equal(*b.Items[1].Deadline) {
		t.Fatal("reverse did not restore original input and deadline")
	}
	untouched, err := db.ProcessRun(ctx, scope, extra[0])
	check(err)
	if untouched.Revision != 1 {
		t.Fatal("unselected instance migrated")
	}
	missing := start("dispatch", "missing", 1, `{}`)
	send("dispatch", "reserve", missing.ID)
	inFlight := start("dispatch", "in-flight", 1, `{"old_amount":9}`)
	manual := preview("manual", []int64{missing.ID, inFlight.ID})
	if manual.Items[0].Reason != "missing_variable:old_amount" || manual.Items[1].Reason != "action_needs_reconciliation" {
		t.Fatalf("manual queues: %+v", manual.Items)
	}
	send("dispatch", "reserve", inFlight.ID)
	stopping := preview("stop-unused", []int64{extra[0], inFlight.ID})
	wave(stopping, "stop-rest", "stop", nil)
	if _, err = db.MigrationWave(ctx, scope, stopping.ID, "late-apply", "apply", []int64{extra[0]}); !errors.Is(err, ErrProcessConflict) {
		t.Fatal("stopped work resumed")
	}
	if _, err = db.MigrationWave(ctx, newTestWorkspace(t, db), stopping.ID, "forbidden", "resume", nil); !errors.Is(err, ErrNotFound) {
		t.Fatal("cross-workspace batch accessible")
	}
	if bin := os.Getenv("WORKFLOW_V5_BINARY"); bin != "" {
		crash, _ := makeRuns("crash", 5)
		batch := preview("crash-batch", crash)
		lock, err := db.db.BeginTx(ctx, nil)
		check(err)
		defer lock.Rollback()
		var held int64
		check(lock.QueryRowContext(ctx, "SELECT id FROM process_runs WHERE id=? FOR UPDATE", crash[2]).Scan(&held))
		args := []string{"process-migration-wave", scope.Workspace, strconv.FormatInt(batch.ID, 10), "restart-wave", "apply"}
		for _, id := range crash {
			args = append(args, strconv.FormatInt(id, 10))
		}
		cmd := exec.CommandContext(ctx, bin, args...)
		cmd.Env = append(os.Environ(), "WORKFLOW_MYSQL_DSN="+dsn, "WORKFLOW_ACTOR="+scope.Actor)
		check(cmd.Start())
		until := time.Now().Add(12 * time.Second)
		count := 0
		for time.Now().Before(until) {
			check(db.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM process_migration_targets WHERE migration_id=? AND status='migrated'", batch.ID).Scan(&count))
			if count == 2 {
				break
			}
			time.Sleep(35 * time.Millisecond)
		}
		killErr := cmd.Process.Kill()
		_ = cmd.Wait()
		check(killErr)
		check(lock.Rollback())
		if count != 2 {
			t.Fatalf("worker halted at %d commits", count)
		}
		signal(crash[3], "drift")
		finished = wave(batch, "restart-wave", "apply", crash)
		if finished.Items[3].Reason != "state_changed" {
			t.Fatal("changed instance advanced")
		}
		for i, id := range crash {
			var n int
			check(db.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM process_events WHERE run_id=? AND kind='wait_migrated'", id).Scan(&n))
			if (i != 3 && n != 1) || (i == 3 && n != 0) {
				t.Fatalf("run %d has %d migrations", id, n)
			}
		}
		t.Log("killed worker before third commit, retried frozen wave: four migrated once, one state change")
	}
	if path := os.Getenv("WORKFLOW_V5_UI_FIXTURE"); path != "" {
		ui, _ := makeRuns("ui", 10)
		author, err := db.GrantConsole(ctx, Scope{Workspace: scope.Workspace, Actor: "author"}, ConsoleAuthor)
		check(err)
		op, err := db.GrantConsole(ctx, scope, ConsoleOperator)
		check(err)
		fixture, err := json.Marshal(map[string]any{"author": author.Token, "operator": op.Token, "ids": ui, "workspace": scope.Workspace, "sample": sid, "batch": b.ID})
		check(err)
		check(os.WriteFile(path, fixture, 0600))
	}
	t.Logf("eight frozen cases, two changed, zero dispatch; batch %d ten selected, two pilots, original receipts verified for all ten", b.ID)
}
