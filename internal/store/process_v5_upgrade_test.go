package store

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/axin2024/workflow-runtime/internal/process"
)

// Copy this test into V4 to generate a backup using only V4's normal store operations.
func TestMySQLProcessV5UpgradeFixture(t *testing.T) {
	mode := os.Getenv("WORKFLOW_V5_UPGRADE_MODE")
	if mode == "" {
		t.Skip("set seed on V4 or resume on an upgraded copy")
	}
	path := os.Getenv("WORKFLOW_V5_UPGRADE_FIXTURE")
	db, _ := openTestStore(t)
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	var f struct {
		Scope     Scope
		Run, Wait int64
		Deadline  time.Time
		Login     string
	}
	if mode == "seed" {
		if SchemaVersion != 19 {
			t.Fatal("fixture requires schema 19")
		}
		f.Scope = newTestWorkspace(t, db)
		def := process.Definition{Start: "reserve", Operations: []string{"reserve"}, Steps: []process.Step{
			{Key: "reserve", Kind: process.Action, Operation: "reserve", Next: "approve", OnFailure: "failed"},
			{Key: "approve", Kind: process.Signal, SignalKind: "approval", AfterSeconds: 7200, Next: "done", OnTimeout: "failed"},
			{Key: "done", Kind: process.End, Result: "succeeded"}, {Key: "failed", Kind: process.End, Result: "failed"}}}
		_, err := db.PublishProcess(ctx, f.Scope, "legacy", 0, def)
		check(err)
		r, err := db.StartProcess(ctx, f.Scope, "legacy", NewProcessRun{Business: "pending-from-v4", Input: json.RawMessage(`{"units":9}`)})
		check(err)
		a, err := db.ClaimProcessAction(ctx, f.Scope, "legacy", "reserve", time.Minute)
		check(err)
		_, err = db.ReportProcessAction(ctx, f.Scope, "legacy", "reserve", a.ID, "legacy-reserved", ProcessActionReport{Epoch: a.Epoch, Outcome: "succeeded", Receipt: "V4-PO-72"})
		check(err)
		r, err = db.ProcessRun(ctx, f.Scope, r.ID)
		check(err)
		w := processTestWait(t, db, r)
		grant, err := db.GrantConsole(ctx, f.Scope, ConsoleAuthor)
		check(err)
		f.Login, err = db.StartConsoleSession(ctx, grant.Token)
		check(err)
		f.Run, f.Wait, f.Deadline = r.ID, w.ID, w.Deadline
		raw, err := json.Marshal(f)
		check(err)
		check(os.WriteFile(path, raw, 0600))
		t.Logf("V4 pending run %d wait %d upstream receipt V4-PO-72", f.Run, f.Wait)
		return
	}
	if mode != "resume" || SchemaVersion != 20 {
		t.Fatal("resume requires schema 20")
	}
	raw, err := os.ReadFile(path)
	check(err)
	check(json.Unmarshal(raw, &f))
	identity, err := db.ConsoleIdentity(ctx, f.Login)
	check(err)
	if identity.Role != ConsoleAuthor || identity.Scope != f.Scope {
		t.Fatal("original console permission changed")
	}
	r, err := db.ProcessRun(ctx, f.Scope, f.Run)
	check(err)
	w := processTestWait(t, db, r)
	if r.Status != "waiting" || w.ID != f.Wait || !w.Deadline.Equal(f.Deadline) {
		t.Fatal("historical wait or deadline changed")
	}
	detail, err := db.ProcessDetail(ctx, f.Scope, f.Run, 0)
	check(err)
	if len(detail.Actions) != 1 || detail.Actions[0].ExternalReceipt == nil || *detail.Actions[0].ExternalReceipt != "V4-PO-72" {
		t.Fatal("old external receipt changed")
	}
	input := ProcessSignalInput{Event: "resume-old", Correlation: r.Business, Kind: "approval", Payload: json.RawMessage(`{"approved":true}`)}
	first, err := db.SubmitProcessSignal(ctx, f.Scope, f.Run, "resume", input)
	check(err)
	again, err := db.SubmitProcessSignal(ctx, f.Scope, f.Run, "resume", input)
	check(err)
	r, err = db.ProcessRun(ctx, f.Scope, f.Run)
	check(err)
	if first.ID != again.ID || first.Outcome != "consumed" || r.Status != "succeeded" {
		t.Fatal("original wait did not complete exactly once")
	}
	t.Logf("V5 retained author session, run %d wait %d and original UTC deadline %s; one signal receipt %d", f.Run, f.Wait, f.Deadline.UTC().Format(time.RFC3339Nano), first.ID)
}
