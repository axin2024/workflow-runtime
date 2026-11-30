package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/axin2024/workflow-runtime/internal/connector"
	"github.com/axin2024/workflow-runtime/internal/console"
	"github.com/axin2024/workflow-runtime/internal/process"
	"github.com/axin2024/workflow-runtime/internal/store"
	"github.com/axin2024/workflow-runtime/internal/workerapi"
)

func TestMySQLManagedConnectors(t *testing.T) {
	db, dsn, scope := processIntegrationStore(t)
	ctx := t.Context()
	t.Setenv("WORKFLOW_MYSQL_DSN", dsn)
	secret := strings.Repeat("test-warehouse-", 3)
	provider := &warehouseFixture{file: filepath.Join(t.TempDir(), "ledger.json"), secret: secret, calls: map[string]int{}}
	target := httptest.NewServer(http.HandlerFunc(provider.handle))
	defer target.Close()

	spec := store.ConnectorSpec{Process: "after_sales", Key: "warehouse", Source: "support", Target: target.URL,
		CredentialRef: "warehouse", Operations: map[string][]string{"adjust": {"qty"}, "undo": {"qty"}}}
	registered, err := db.RegisterConnector(ctx, scope, spec)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(registered.SecretVariable(), secret)
	other := scope
	other.Workspace += "-other"
	if err = db.CreateWorkspace(ctx, other.Workspace); err != nil {
		t.Fatal(err)
	}
	different, err := db.RegisterConnector(ctx, other, spec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ConnectorByID(ctx, other, registered.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("cross-scope catalog", err)
	}
	spec.Process = "other_process"
	differentProject, err := db.RegisterConnector(ctx, scope, spec)
	if err != nil {
		t.Fatal(err)
	}
	if result := connector.NewAdapter().Probe(ctx, registered.ConnectorCatalogEntry); !result.Handshake || !result.Lookup {
		t.Fatalf("catalog check: %+v", result)
	}
	if result := connector.NewAdapter().Probe(ctx, different.ConnectorCatalogEntry); result.Handshake || result.Lookup {
		t.Fatalf("credential escaped workspace: %+v", result)
	}
	definition := fixtureConnectorDefinition()
	if version, err := db.PublishProcess(ctx, scope, registered.Process, 0, definition); err != nil || version.Revision != 1 {
		t.Fatalf("publication: %+v %v", version, err)
	}
	if _, err = db.GrantConsole(ctx, scope, store.ConsoleOperator); err != nil {
		t.Fatal(err)
	}
	if err = db.SetProcessDuty(ctx, scope, scope.Actor, "reviewer"); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(workerapi.Handler(db, log.New(io.Discard, "", 0)))
	defer server.Close()
	request := func(method, token, path string, raw []byte, code int) store.ConnectorEventReceipt {
		t.Helper()
		status, headers, body, err := processConnectorRequest(ctx, server.Client(), method, server.URL+path, token, "", raw)
		if status != code || err != nil || headers.Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s expected %d, got %d %v %s", method, path, code, status, err, body)
		}
		var receipt store.ConnectorEventReceipt
		if json.Unmarshal(body, &receipt) != nil {
			t.Fatalf("event receipt: %s", body)
		}
		return receipt
	}
	send := func(token, event, source, kind, data string, run int64, code int) store.ConnectorEventReceipt {
		t.Helper()
		raw, err := json.Marshal(store.ConnectorEventInput{Event: event, Source: source, Type: kind, Run: run, Payload: json.RawMessage(data)})
		if err != nil {
			t.Fatal(err)
		}
		receipt := request("POST", token, "/connector-events", raw, code)
		if receipt.Event != event {
			t.Fatalf("receipt for %s: %+v", event, receipt)
		}
		return receipt
	}
	start := func(qty int) int64 {
		t.Helper()
		id := fmt.Sprintf("OPEN-%d", qty)
		raw := fmt.Sprintf("{\"case\":\"RETURN-%d\",\"amount\":%d,\"internal_note\":\"private fixture note\"}", qty, qty)
		receipt := send(registered.Token, id, "support", "opened", raw, 0, 202)
		if receipt.Run == nil || receipt.State != "triggered" || len(receipt.Fields) != 1 || receipt.Fields[0] != "quantity" {
			t.Fatalf("start receipt: %+v", receipt)
		}
		return *receipt.Run
	}
	detail := func(run int64) store.ProcessRunDetail {
		t.Helper()
		out, err := db.ProcessDetail(ctx, scope, run, 0)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	approve := func(run int64) {
		t.Helper()
		result := detail(run)
		if len(result.Tasks) != 1 {
			t.Fatalf("run %d has no approval: %+v", run, result.Tasks)
		}
		task := result.Tasks[0]
		claimed, err := db.ChangeProcessTask(ctx, scope, task.ID, "claim-approval", store.ProcessTaskInput{Action: "claim", Revision: task.Revision, ClaimSecs: 60})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.ChangeProcessTask(ctx, scope, task.ID, "approve-case", store.ProcessTaskInput{Action: "approve", Revision: claimed.Revision}); err != nil {
			t.Fatal(err)
		}
	}
	dispatch := func(want int) {
		t.Helper()
		var output strings.Builder
		if err := runConnectorDispatch(ctx, []string{"--once"}, &output); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(output.String(), fmt.Sprintf("\"handled\":%d", want)) {
			t.Fatalf("dispatch handled: %s", output.String())
		}
	}
	expectAction := func(run int64, state string) store.ProcessAction {
		t.Helper()
		result := detail(run)
		if len(result.Actions) == 0 || result.Actions[len(result.Actions)-1].Status != state {
			t.Fatalf("run %d expected last action %s got %+v", run, state, result)
		}
		return result.Actions[len(result.Actions)-1]
	}
	first := start(3)
	const firstPayload = `{"case":"RETURN-3","amount":3,"internal_note":"private fixture note"}`
	replay := send(registered.Token, "OPEN-3", "support", "opened", firstPayload, 0, 200)
	if replay.Run == nil || *replay.Run != first || replay.Deliveries != 2 {
		t.Fatalf("duplicate receipt: %+v", replay)
	}
	conflict := send(registered.Token, "OPEN-3", "support", "opened", strings.Replace(firstPayload, ":3", ":9", 1), 0, 409)
	if conflict.Conflicts != 1 || conflict.Run == nil || *conflict.Run != first {
		t.Fatalf("conflict replaced receipt: %+v", conflict)
	}
	request("GET", different.Token, "/connector-events/OPEN-3", nil, 404)
	request("GET", differentProject.Token, "/connector-events/OPEN-3", nil, 404)
	if receipt := send(differentProject.Token, "OTHER-PROJECT", "support", "received", `{"case":"RETURN-3"}`, first, 202); receipt.Run != nil || receipt.State != "unmatched" {
		t.Fatalf("cross-project source matched: %+v", receipt)
	}
	send(registered.Token, "WRONG-SOURCE", "untrusted", "opened", firstPayload, 0, 422)
	send(registered.Token, "NO-MATCH", "support", "unknown", firstPayload, 0, 202)
	var deliveries sync.WaitGroup
	const parallel = 8
	results := make(chan error, parallel)
	for range parallel {
		deliveries.Go(func() {
			const input = `{"event_id":"OPEN-CONCURRENT","source":"support","type":"opened","payload":{"case":"RETURN-PARALLEL","amount":2}}`
			status, _, _, sendErr := processConnectorRequest(ctx, server.Client(), "POST", server.URL+"/connector-events", registered.Token, "", []byte(input))
			if sendErr == nil && status != 200 && status != 202 {
				sendErr = fmt.Errorf("concurrent receipt status %d", status)
			}
			results <- sendErr
		})
	}
	deliveries.Wait()
	close(results)
	for sendErr := range results {
		if sendErr != nil {
			t.Fatal(sendErr)
		}
	}
	if receipt := request("GET", registered.Token, "/connector-events/OPEN-CONCURRENT", nil, 200); receipt.Deliveries != parallel || receipt.Run == nil {
		t.Fatalf("concurrent event receipt: %+v", receipt)
	}
	if receipt := send(registered.Token, "SIGNAL-3", "support", "received", `{"case":"RETURN-3","delivery":"parcel-3"}`, 0, 202); receipt.SignalOutcome == nil || *receipt.SignalOutcome != "waiting_for_match" {
		t.Fatalf("early signal not held: %+v", receipt)
	}
	approve(first)
	dispatch(1)
	action3 := expectAction(first, "succeeded")
	if provider.snapshot(t).Net != 3 || action3.ConnectorAttempts != 1 || detail(first).Run.Status != "succeeded" {
		t.Fatal("lost-response lookup did not resume")
	}
	if receipt := request("GET", registered.Token, "/connector-events/SIGNAL-3", nil, 200); receipt.SignalOutcome == nil || *receipt.SignalOutcome != "consumed" {
		t.Fatalf("signal outcome not updated: %+v", receipt)
	}
	second := start(5)
	approve(second)
	dispatch(1)
	action5 := expectAction(second, "unknown")
	if action5.ConnectorHold != "lookup_unconfirmed" || provider.snapshot(t).Net != 8 || detail(second).Run.Status != "reconcile" {
		t.Fatalf("unknown provider receipt not preserved: %+v", action5)
	}
	if err = db.ScheduleManagedLookup(ctx, scope, action5.ID, second); err != nil {
		t.Fatal(err)
	}
	dispatch(1)
	expectAction(second, "unknown")
	if provider.requestCount(action5.Key) != 1 {
		t.Fatal("unknown outcome repeated a write")
	}
	if os.Getenv("WORKFLOW_V4_BROWSER_MODULE") != "" {
		exerciseConnectorWorkbench(t, db, scope, registered.ID, second, action5.ID)
	}
	provider.mu.Lock()
	provider.lookupRestored = true
	provider.mu.Unlock()
	if err = db.ScheduleManagedLookup(ctx, scope, action5.ID, second); err != nil {
		t.Fatal(err)
	}
	dispatch(1)
	expectAction(second, "succeeded")

	third := start(7)
	approve(third)
	dispatch(1)
	initial := expectAction(third, "ready")
	if initial.ConnectorHold != "retry_confirmed_absent" || provider.snapshot(t).Net != 8 {
		t.Fatalf("confirmed absence did not schedule retry: %+v", initial)
	}
	time.Sleep(1100 * time.Millisecond)
	dispatch(1)
	finished := expectAction(third, "succeeded")
	if initial.Key != finished.Key || finished.ConnectorAttempts != 2 {
		t.Fatalf("operation key changed: %+v %+v", initial, finished)
	}
	for range 2 {
		if _, err = db.CancelProcess(ctx, scope, third, "cancel-return-7"); err != nil {
			t.Fatal(err)
		}
	}
	dispatch(1)
	reversed := expectAction(third, "succeeded")
	if reversed.Key == finished.Key || reversed.OriginalReceipt == nil || *reversed.OriginalReceipt != *finished.ExternalReceipt ||
		detail(third).Run.Status != "cancelled" || provider.snapshot(t).Net != 8 || provider.requestCount(reversed.Key) != 1 {
		t.Fatalf("compensation was not once-only: %+v", reversed)
	}

	definition.Events[1].Business = "return_ref"
	definition.Events[1].Fields = map[string]string{"proof_id": "proof"}
	if _, err = db.PublishProcess(ctx, scope, registered.Process, 1, definition); err != nil {
		t.Fatal(err)
	}
	if receipt := send(registered.Token, "SIGNAL-OLD", "support", "received", `{"case":"RETURN-5","delivery":"original-mapping"}`, 0, 202); receipt.Revision == nil || *receipt.Revision != 1 || receipt.SignalOutcome == nil || *receipt.SignalOutcome != "consumed" {
		t.Fatalf("old mapping snapshot lost: %+v", receipt)
	}
	fourth := start(9)
	approve(fourth)
	if err = db.SetConnectorEnabled(ctx, scope, registered.ID, false); err != nil {
		t.Fatal(err)
	}
	if held := expectAction(fourth, "ready"); held.ConnectorHold != "connector_disabled" {
		t.Fatalf("disabled action: %+v", held)
	}
	if pending, err := db.ConnectorPendingActions(ctx, scope, registered.ID); err != nil || len(pending) != 1 || pending[0].Run != fourth {
		t.Fatalf("disabled pending queue: %+v %v", pending, err)
	}
	if receipt := send(registered.Token, "DISABLED", "support", "opened", `{"case":"RETURN-BLOCKED","amount":10}`, 0, 409); receipt.State != "blocked" {
		t.Fatalf("disabled intake: %+v", receipt)
	}
	dispatch(0)
	ledger := provider.snapshot(t)
	if ledger.Net != 8 || len(ledger.Results) != 4 || provider.requestCount(action3.Key) != 1 || provider.requestCount(action5.Key) != 1 {
		t.Fatalf("unexpected durable inventory ledger: %+v", ledger)
	}
	if dir := os.Getenv("WORKFLOW_V4_EVIDENCE"); dir != "" {
		raw, err := json.MarshalIndent(map[string]any{"ledger": ledger, "recovered": action5.Key, "retry": finished.Key, "compensation": reversed.Key,
			"duplicate_run": first, "original_version": 1, "published_version": 2}, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, "operations.json"), raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("WFR-01–05: run=%d, lost response and unknown results resolved, same-key retry %s, reverse %s, net=%d", first, finished.Key, reversed.Key, ledger.Net)
}

func fixtureConnectorDefinition() process.Definition {
	return process.Definition{
		Start: "approve", Operations: []string{"adjust", "undo"},
		Events: []process.EventMapping{
			{Connector: "warehouse", EventType: "opened", Business: "case", Fields: map[string]string{"quantity": "amount"}},
			{Connector: "warehouse", EventType: "received", Business: "case", Signal: "received", Fields: map[string]string{"delivery_id": "delivery"}},
		},
		Steps: []process.Step{
			{Key: "approve", Kind: process.Approval, AfterSeconds: 3600, Role: "reviewer", Next: "inventory", OnTimeout: "denied", OnFailure: "denied"},
			{Key: "inventory", Kind: process.Action, Operation: "adjust", Compensation: "undo", Next: "receive", OnFailure: "denied",
				Connector: &process.ActionBinding{Key: "warehouse", Timeout: 1, Attempts: 3, Arguments: map[string]string{"qty": "quantity"}}},
			{Key: "receive", Kind: process.Signal, SignalKind: "received", AfterSeconds: 3600, Next: "done", OnTimeout: "denied"},
			{Key: "done", Kind: process.End, Result: "succeeded"},
			{Key: "denied", Kind: process.End, Result: "failed"},
		},
	}
}

type warehouseFixture struct {
	mu             sync.Mutex
	file, secret   string
	lookupRestored bool
	calls          map[string]int
}

type warehouseLedger struct {
	Net     int                       `json:"net"`
	Results map[string]warehouseEntry `json:"operations"`
}

type warehouseEntry struct {
	Receipt  string `json:"receipt"`
	Quantity int    `json:"quantity"`
}

func (f *warehouseFixture) read() (warehouseLedger, error) {
	out := warehouseLedger{Results: map[string]warehouseEntry{}}
	raw, err := os.ReadFile(f.file)
	if errors.Is(err, os.ErrNotExist) {
		return out, nil
	}
	if err == nil {
		err = json.Unmarshal(raw, &out)
	}
	return out, err
}

func (f *warehouseFixture) snapshot(t *testing.T) warehouseLedger {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	out, err := f.read()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func (f *warehouseFixture) requestCount(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[key]
}

func (f *warehouseFixture) handle(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+f.secret {
		w.WriteHeader(401)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	ledger, err := f.read()
	if err != nil {
		w.WriteHeader(503)
		return
	}
	write := func(out any) { w.Header().Set("Content-Type", "application/json"); _ = json.NewEncoder(w).Encode(out) }
	if r.Method == "GET" {
		if r.URL.Path == "/healthz" {
			write(map[string]bool{"ready": true})
			return
		}
		key, ok := strings.CutPrefix(r.URL.Path, "/operations/")
		if !ok {
			w.WriteHeader(404)
			return
		}
		result := store.ConnectorOperationResult{Key: key, State: "not_applied"}
		if prior, found := ledger.Results[key]; found {
			if prior.Quantity == 5 && !f.lookupRestored {
				w.WriteHeader(503)
				return
			}
			result.State, result.Receipt = "applied", prior.Receipt
		}
		write(result)
		return
	}
	var operation store.ConnectorOperation
	var args map[string]int
	if r.Method != "POST" || r.URL.Path != "/operations" || json.NewDecoder(r.Body).Decode(&operation) != nil ||
		json.Unmarshal(operation.Arguments, &args) != nil || len(args) != 1 || args["qty"] < 1 ||
		operation.Key == "" || r.Header.Get("Idempotency-Key") != operation.Key {
		w.WriteHeader(400)
		return
	}
	f.calls[operation.Key]++
	if prior, found := ledger.Results[operation.Key]; found {
		write(store.ConnectorOperationResult{Key: operation.Key, State: "applied", Receipt: prior.Receipt})
		return
	}
	qty := args["qty"]
	if operation.Operation == "undo" {
		matched := false
		for _, prior := range ledger.Results {
			if operation.OriginalReceipt != nil && *operation.OriginalReceipt == prior.Receipt && qty == prior.Quantity {
				matched = true
				break
			}
		}
		if !matched {
			w.WriteHeader(422)
			return
		}
		qty = -qty
	} else if operation.Operation != "adjust" {
		w.WriteHeader(422)
		return
	}
	if qty == 7 && f.calls[operation.Key] == 1 {
		w.WriteHeader(503)
		return
	}
	entry := warehouseEntry{Receipt: fmt.Sprintf("WAREHOUSE-%d", len(ledger.Results)+1), Quantity: qty}
	ledger.Results[operation.Key] = entry
	ledger.Net += qty
	raw, err := json.Marshal(ledger)
	if err == nil {
		err = os.WriteFile(f.file+".new", raw, 0600)
	}
	if err == nil {
		err = os.Rename(f.file+".new", f.file)
	}
	if err != nil {
		w.WriteHeader(503)
		return
	}
	if qty == 3 || qty == 5 {
		connection, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = connection.Close()
		}
		return
	}
	write(store.ConnectorOperationResult{Key: operation.Key, State: "applied", Receipt: entry.Receipt})
}

func exerciseConnectorWorkbench(t *testing.T, db *store.Store, scope store.Scope, catalog, run, action int64) {
	t.Helper()
	operator, err := db.GrantConsole(t.Context(), scope, store.ConsoleOperator)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := db.GrantConsole(t.Context(), store.Scope{Workspace: scope.Workspace, Actor: "catalog-admin"}, store.ConsoleAdmin)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := console.Handler(db, log.New(io.Discard, "", 0), false)
	if err != nil {
		t.Fatal(err)
	}
	service := httptest.NewServer(handler)
	defer service.Close()
	definition, err := json.Marshal(fixtureConnectorDefinition())
	if err != nil {
		t.Fatal(err)
	}
	input, err := json.Marshal(map[string]any{"origin": service.URL, "admin": admin.Token, "operator": operator.Token, "catalog": catalog,
		"run": run, "action": action, "definition": string(definition)})
	if err != nil {
		t.Fatal(err)
	}
	command := exec.CommandContext(t.Context(), "node", "../../scripts/test-managed-connectors.cjs")
	command.Stdin = strings.NewReader(string(input))
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("connector workbench: %v %s", err, output)
	}
	t.Log(strings.TrimSpace(string(output)))
}
