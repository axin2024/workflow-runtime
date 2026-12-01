package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"

	"github.com/axin2024/workflow-runtime/internal/process"
)

type TrialFilter struct {
	Process string   `json:"process"`
	Source  int      `json:"source"`
	Target  int      `json:"target"`
	Status  string   `json:"status"`
	Step    string   `json:"exception_step,omitempty"`
	Redact  []string `json:"redact,omitempty"`
	Limit   int      `json:"limit"`
}

type ProcessCollection struct {
	ID             int64
	Process        string
	Source, Target int
	Actor          string
}

func (s *Store) RecentProcessCollections(ctx context.Context, scope Scope, trials bool) ([]ProcessCollection, error) {
	if scope.validate() != nil {
		return nil, ErrInvalidProcess
	}
	table, actor := "process_migration_batches", "b.previewed_by"
	if trials {
		table, actor = "process_trial_sets", "b.selected_by"
	}
	rows, err := s.db.QueryContext(ctx, "SELECT b.id,p.process_key,b.source_rev,b.target_rev,"+actor+" FROM "+table+" b JOIN workspaces w ON w.id=b.workspace_id JOIN process_names p ON p.id=b.process_id AND p.workspace_id=b.workspace_id WHERE w.workspace_key=? ORDER BY b.id DESC LIMIT 30", scope.Workspace)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []ProcessCollection{}
	for rows.Next() {
		var v ProcessCollection
		if err = rows.Scan(&v.ID, &v.Process, &v.Source, &v.Target, &v.Actor); err != nil {
			return nil, err
		}
		items = append(items, v)
	}
	return items, rows.Err()
}

type TrialFact struct {
	Step      string `json:"step"`
	Kind      string `json:"kind"`
	Status    string `json:"status"`
	Operation string `json:"operation,omitempty"`
	Receipt   string `json:"receipt,omitempty"`
}
type TrialSample struct {
	Run   int64           `json:"run"`
	Input json.RawMessage `json:"input"`
	Facts []TrialFact     `json:"history"`
}
type TrialNode struct {
	Step, Kind, Result, Exit, Operation, Receipt string
	WaitSeconds                                  int
}
type TrialDiff struct {
	Run            int64
	Source, Target []TrialNode
	Changed        bool
}
type ProcessTrial struct {
	ID             int64
	Process        string
	Source, Target int
	Actor          string
	Cases          []TrialDiff
	Differences    int
}

func (s *Store) FreezeProcessTrial(ctx context.Context, scope Scope, request string, f TrialFilter) (int64, error) {
	if scope.validate() != nil || !processReference.MatchString(request) || !process.ValidKey(f.Process) || f.Source < 1 || f.Target <= f.Source ||
		(f.Status != "succeeded" && f.Status != "failed" && f.Status != "cancelled") || (f.Step != "" && !process.ValidKey(f.Step)) || f.Limit < 1 || f.Limit > 100 || len(f.Redact) > 64 {
		return 0, ErrInvalidProcess
	}
	f.Redact = slices.Clone(f.Redact)
	slices.Sort(f.Redact)
	f.Redact = slices.Compact(f.Redact)
	for _, field := range f.Redact {
		if !process.ValidKey(field) {
			return 0, ErrInvalidProcess
		}
	}
	raw, err := json.Marshal(f)
	if err != nil {
		return 0, err
	}
	digest := sha256.Sum256(raw)
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	ws, err := workspaceID(ctx, tx, scope.Workspace)
	if err != nil {
		return 0, err
	}
	source, err := loadProcessVersion(ctx, tx, ws, f.Process, f.Source)
	if err != nil {
		return 0, err
	}
	if _, err = loadProcessVersion(ctx, tx, ws, f.Process, f.Target); err != nil {
		return 0, err
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO process_trial_sets(workspace_id,process_id,source_rev,target_rev,request_key,spec_hash,selected_by)
		VALUES (?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE id=LAST_INSERT_ID(id)`, ws, source.ID, f.Source, f.Target, request, digest[:], scope.Actor)
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	created, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	if created != 1 {
		var previous []byte
		if err = tx.QueryRowContext(ctx, "SELECT spec_hash FROM process_trial_sets WHERE workspace_id=? AND id=? FOR UPDATE", ws, id).Scan(&previous); err != nil {
			return 0, err
		}
		if !bytes.Equal(previous, digest[:]) {
			return 0, ErrProcessConflict
		}
		return id, tx.Commit()
	}
	query := `SELECT r.id,COALESCE(r.migration_input,r.input) FROM process_runs r WHERE r.workspace_id=? AND r.process_id=? AND r.definition_rev=? AND r.status=?`
	args := []any{ws, source.ID, f.Source, f.Status}
	if f.Step != "" {
		query += ` AND (r.step_key=? OR EXISTS(SELECT 1 FROM process_waits w WHERE w.workspace_id=r.workspace_id AND w.run_id=r.id AND w.step_key=? AND w.status IN ('rejected','timeout','cancelled'))
		OR EXISTS(SELECT 1 FROM process_actions a WHERE a.workspace_id=r.workspace_id AND a.run_id=r.id AND a.step_key=? AND a.status IN ('failed','unknown')))`
		args = append(args, f.Step, f.Step, f.Step)
	}
	rows, err := tx.QueryContext(ctx, query+" ORDER BY r.id DESC LIMIT ?", append(args, f.Limit)...)
	if err != nil {
		return 0, err
	}
	var samples []TrialSample
	for rows.Next() {
		var v TrialSample
		if err = rows.Scan(&v.Run, &v.Input); err != nil {
			rows.Close()
			return 0, err
		}
		samples = append(samples, v)
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()
	for _, v := range samples {
		var fields map[string]json.RawMessage
		if err = json.Unmarshal(v.Input, &fields); err != nil {
			return 0, err
		}
		for _, name := range f.Redact {
			delete(fields, name)
		}
		if v.Input, err = json.Marshal(fields); err != nil {
			return 0, err
		}
		v.Facts, err = readTrialFacts(ctx, tx, ws, v.Run)
		if err != nil {
			return 0, err
		}
		data, err := json.Marshal(v)
		if err != nil {
			return 0, err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO process_trial_samples(workspace_id,set_id,run_id,snapshot) VALUES (?,?,?,?)", ws, id, v.Run, data); err != nil {
			return 0, err
		}
	}
	return id, tx.Commit()
}

func readTrialFacts(ctx context.Context, tx *sql.Tx, ws, id int64) ([]TrialFact, error) {
	rows, err := tx.QueryContext(ctx, `SELECT step_key,kind,status,'' op,'' receipt,iteration FROM process_waits WHERE workspace_id=? AND run_id=?
		UNION ALL SELECT step_key,IF(direction='forward','action','compensation'),status,operation_name,COALESCE(external_receipt,''),iteration FROM process_actions WHERE workspace_id=? AND run_id=?
		UNION ALL SELECT step_key,'children',status,'','',iteration FROM process_child_groups WHERE workspace_id=? AND parent_run_id=?
		ORDER BY iteration,kind`, ws, id, ws, id, ws, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	facts := []TrialFact{}
	for rows.Next() {
		var f TrialFact
		var seq uint64
		if err = rows.Scan(&f.Step, &f.Kind, &f.Status, &f.Operation, &f.Receipt, &seq); err != nil {
			return nil, err
		}
		facts = append(facts, f)
	}
	return facts, rows.Err()
}

// Trial execution only consumes immutable inputs and facts. No action dispatcher is available here.
func traceTrial(def process.Definition, sample TrialSample) []TrialNode {
	trace := []TrialNode{}
	name := def.Start
	for i := 0; i < len(def.Steps) && name != ""; i++ {
		step, ok := def.Step(name)
		if !ok {
			break
		}
		node := TrialNode{Step: name, Kind: step.Kind, WaitSeconds: step.AfterSeconds}
		switch step.Kind {
		case process.End:
			node.Result = step.Result
		case process.Branch:
			node.Exit, ok = step.BranchExit(sample.Input)
			if ok {
				node.Result = "matched"
			} else {
				node.Result = "input_required"
			}
		default:
			node.Result = "awaiting_recorded_input"
			node.Operation = step.Operation
			for _, f := range sample.Facts {
				if f.Step != name || f.Kind != step.Kind || f.Status == "migrated" || (step.Kind == process.Action && f.Operation != step.Operation) {
					continue
				}
				node.Result, node.Receipt = f.Status, f.Receipt
				switch f.Status {
				case "accepted", "succeeded":
					node.Exit = step.Next
				case "timeout":
					if step.Kind == process.Timer {
						node.Exit = step.Next
					} else {
						node.Exit = step.OnTimeout
					}
				case "failed", "rejected":
					node.Exit = step.OnFailure
				}
				break
			}
		}
		trace = append(trace, node)
		if step.Compensation != "" {
			for _, f := range sample.Facts {
				if f.Kind == "compensation" && f.Step == name {
					rev := TrialNode{Step: name, Kind: f.Kind, Operation: step.Compensation, Result: "awaiting_recorded_input"}
					if f.Operation == step.Compensation {
						rev.Result, rev.Receipt = f.Status, f.Receipt
					}
					trace = append(trace, rev)
				}
			}
		}
		name = node.Exit
	}
	return trace
}

func (s *Store) ProcessTrial(ctx context.Context, scope Scope, id int64) (ProcessTrial, error) {
	var out ProcessTrial
	if scope.validate() != nil || id <= 0 {
		return out, ErrInvalidProcess
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	ws, err := workspaceID(ctx, tx, scope.Workspace)
	if err != nil {
		return out, err
	}
	err = tx.QueryRowContext(ctx, `SELECT t.id,p.process_key,t.source_rev,t.target_rev,t.selected_by FROM process_trial_sets t JOIN process_names p ON p.id=t.process_id AND p.workspace_id=t.workspace_id WHERE t.workspace_id=? AND t.id=?`, ws, id).Scan(&out.ID, &out.Process, &out.Source, &out.Target, &out.Actor)
	if errors.Is(err, sql.ErrNoRows) {
		return out, ErrNotFound
	}
	if err != nil {
		return out, err
	}
	old, err := loadProcessVersion(ctx, tx, ws, out.Process, out.Source)
	if err != nil {
		return out, err
	}
	next, err := loadProcessVersion(ctx, tx, ws, out.Process, out.Target)
	if err != nil {
		return out, err
	}
	rows, err := tx.QueryContext(ctx, "SELECT snapshot FROM process_trial_samples WHERE workspace_id=? AND set_id=? ORDER BY run_id", ws, id)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	out.Cases = []TrialDiff{}
	for rows.Next() {
		var data []byte
		var sample TrialSample
		if err = rows.Scan(&data); err != nil {
			return out, err
		}
		if err = json.Unmarshal(data, &sample); err != nil {
			return out, err
		}
		diff := TrialDiff{Run: sample.Run, Source: traceTrial(old.Definition, sample), Target: traceTrial(next.Definition, sample)}
		diff.Changed = !slices.Equal(diff.Source, diff.Target)
		if diff.Changed {
			out.Differences++
		}
		out.Cases = append(out.Cases, diff)
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	return out, tx.Commit()
}
