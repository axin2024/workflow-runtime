package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/axin2024/workflow-runtime/internal/process"
)

type MigrationPolicy struct {
	Variables map[string]string `json:"variables,omitempty"` // destination field to source field
	Required  []string          `json:"required,omitempty"`
	Reverse   map[string]string `json:"reverse,omitempty"`
	Timer     string            `json:"timer"`
}

func (p MigrationPolicy) valid(mapping map[string]string) bool {
	if p.Timer != "keep_deadline" || len(p.Variables) > 64 || len(p.Required) > 64 || len(p.Reverse) > process.MaxSteps {
		return false
	}
	for k, v := range p.Variables {
		if !process.ValidKey(k) || !process.ValidKey(v) {
			return false
		}
	}
	for _, k := range p.Required {
		if !process.ValidKey(k) {
			return false
		}
	}
	for k, v := range p.Reverse {
		if !process.ValidKey(k) || !process.ValidKey(v) || mapping[v] != k {
			return false
		}
	}
	return true
}

func (p MigrationPolicy) mapped(input json.RawMessage, target process.Definition) (json.RawMessage, string, error) {
	var source map[string]json.RawMessage
	if err := json.Unmarshal(input, &source); err != nil {
		return nil, "", err
	}
	fields := make(map[string]json.RawMessage, len(source)+len(p.Variables))
	for k, v := range source {
		fields[k] = v
	}
	for dst, src := range p.Variables {
		value := source[src]
		if len(value) == 0 || string(value) == "null" {
			return nil, "missing_variable:" + src, nil
		}
		fields[dst] = value
	}
	for _, field := range p.Required {
		if val := fields[field]; len(val) == 0 || string(val) == "null" {
			return nil, "missing_variable:" + field, nil
		}
	}
	raw, err := json.Marshal(fields)
	if err != nil {
		return nil, "", err
	}
	for _, step := range target.Steps {
		if step.Kind == process.Branch {
			if _, ok := step.BranchExit(raw); !ok {
				return nil, "invalid_integer:" + step.Condition.Field, nil
			}
		}
	}
	return raw, "", nil
}

func checkMigrationInputs(ctx context.Context, tx *sql.Tx, ws int64, item *ProcessMigrationItem, source, target ProcessVersion, p MigrationPolicy) error {
	run, err := loadProcessRun(ctx, tx, ws, item.Run, false)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if run.process != source.ID || run.Revision != source.Revision {
		return nil
	}
	switch run.Status {
	case "succeeded", "failed", "cancelled":
		item.State, item.Reason = "skipped", "already_terminal"
		return nil
	}
	var pending bool
	err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM process_actions WHERE workspace_id=? AND run_id=? AND status IN ('ready','leased','unknown'))", ws, item.Run).Scan(&pending)
	if err != nil {
		return err
	}
	if pending {
		item.State, item.Reason = "skipped", "action_needs_reconciliation"
		return nil
	}
	if item.State == "ready" {
		_, reason, err := p.mapped(run.Input, target.Definition)
		if err != nil {
			return err
		}
		if reason != "" {
			item.State, item.Reason = "skipped", reason
		}
	}
	return nil
}

// Each specified instance commits separately. Retrying the same command visits the frozen IDs again.
func (s *Store) MigrationWave(ctx context.Context, scope Scope, id int64, key, command string, targets []int64) (ProcessMigration, error) {
	if scope.validate() != nil || id <= 0 || !processReference.MatchString(key) {
		return ProcessMigration{}, ErrInvalidProcess
	}
	switch command {
	case "apply", "reverse":
		if len(targets) == 0 || len(targets) > 100 {
			return ProcessMigration{}, ErrInvalidProcess
		}
	case "pause", "resume", "stop":
		if len(targets) != 0 {
			return ProcessMigration{}, ErrInvalidProcess
		}
	default:
		return ProcessMigration{}, ErrInvalidProcess
	}
	targets = slices.Clone(targets)
	slices.Sort(targets)
	for i, n := range targets {
		if n <= 0 || (i > 0 && targets[i-1] == n) {
			return ProcessMigration{}, ErrInvalidProcess
		}
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ProcessMigration{}, err
	}
	defer tx.Rollback()
	ws, err := workspaceID(ctx, tx, scope.Workspace)
	if err != nil {
		return ProcessMigration{}, err
	}
	b, err := loadProcessMigration(ctx, tx, ws, id, true)
	if err != nil {
		return b, err
	}
	if !b.Staged {
		return b, ErrProcessConflict
	}
	for _, run := range targets {
		if !slices.ContainsFunc(b.Items, func(i ProcessMigrationItem) bool { return i.Run == run }) {
			return b, ErrInvalidProcess
		}
	}
	var previous, actor string
	var selected []byte
	err = tx.QueryRowContext(ctx, "SELECT command,targets,actor FROM process_migration_waves WHERE workspace_id=? AND migration_id=? AND request_key=?", ws, id, key).Scan(&previous, &selected, &actor)
	if err == nil {
		var old []int64
		if err = json.Unmarshal(selected, &old); err != nil {
			return b, err
		}
		if previous != command || actor != scope.Actor || !slices.Equal(old, targets) {
			return b, ErrProcessConflict
		}
	} else if errors.Is(err, sql.ErrNoRows) {
		next := b.WaveState
		switch command {
		case "apply", "pause":
			if next != "open" {
				return b, ErrProcessConflict
			}
			if command == "pause" {
				next = "paused"
			}
		case "resume":
			if next != "paused" {
				return b, ErrProcessConflict
			}
			next = "open"
		case "stop":
			if next != "open" && next != "paused" {
				return b, ErrProcessConflict
			}
			next = "stopped"
		}
		raw, err := json.Marshal(targets)
		if err != nil {
			return b, err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO process_migration_waves(workspace_id,migration_id,request_key,actor,command,targets) VALUES(?,?,?,?,?,?)", ws, id, key, scope.Actor, command, raw); err != nil {
			return b, err
		}
		if next != b.WaveState {
			if _, err = tx.ExecContext(ctx, "UPDATE process_migration_batches SET wave_state=? WHERE workspace_id=? AND id=?", next, ws, id); err != nil {
				return b, err
			}
		}
	} else {
		return b, err
	}
	if err = tx.Commit(); err != nil {
		return b, err
	}
	for _, run := range targets {
		if err = s.applyWaveTarget(ctx, ws, id, run, scope.Actor, key, command); err != nil {
			return b, err
		}
	}
	return s.ProcessMigration(ctx, scope, id)
}

func (s *Store) applyWaveTarget(ctx context.Context, ws, id, runID int64, actor, key, command string) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	b, err := loadProcessMigration(ctx, tx, ws, id, true)
	if err != nil {
		return err
	}
	pos := slices.IndexFunc(b.Items, func(i ProcessMigrationItem) bool { return i.Run == runID })
	if pos < 0 {
		return ErrNotFound
	}
	item := b.Items[pos]
	if command == "reverse" {
		if item.Reversed != nil {
			return tx.Commit()
		}
		if item.State != "migrated" {
			return ErrProcessConflict
		}
		if err = reverseWaveTarget(ctx, tx, ws, b, item, actor, key); err != nil {
			return err
		}
		return tx.Commit()
	}
	if item.State != "ready" {
		return tx.Commit()
	}
	if b.WaveState != "open" {
		return ErrProcessConflict
	}
	target, err := loadProcessVersion(ctx, tx, ws, b.Process, b.Target)
	if err != nil {
		return err
	}
	run, err := loadProcessRun(ctx, tx, ws, runID, true)
	if err != nil {
		return err
	}
	if item.Transition != nil && run.Transition == *item.Transition && run.Revision == b.Source && run.Status == "waiting" {
		raw, reason, err := b.Policy.mapped(run.Input, target.Definition)
		if err != nil {
			return err
		}
		if reason != "" {
			return ErrProcessConflict
		}
		if _, err = tx.ExecContext(ctx, "UPDATE process_migration_targets SET before_input=? WHERE workspace_id=? AND migration_id=? AND run_id=?", run.Input, ws, id, runID); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "UPDATE process_runs SET migration_input=? WHERE workspace_id=? AND id=?", raw, ws, runID); err != nil {
			return err
		}
	}
	if err = applyProcessMigrationItem(ctx, tx, ws, id, actor, b.Source, target, item); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE process_migration_targets SET after_transition=observed_transition+1
		WHERE workspace_id=? AND migration_id=? AND run_id=? AND status='migrated'`, ws, id, runID)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE process_migration_batches SET wave_state='done',applied_by=?,applied_at=UTC_TIMESTAMP(6)
		WHERE workspace_id=? AND id=? AND NOT EXISTS(SELECT 1 FROM process_migration_targets WHERE workspace_id=? AND migration_id=? AND status='ready')`, actor, ws, id, ws, id)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func reverseWaveTarget(ctx context.Context, tx *sql.Tx, ws int64, b ProcessMigration, item ProcessMigrationItem, actor, key string) error {
	run, err := loadProcessRun(ctx, tx, ws, item.Run, true)
	if err != nil {
		return err
	}
	if b.Policy.Reverse[item.NewStep] != item.OldStep || item.NewWait == nil || item.Transition == nil || item.Deadline == nil {
		return ErrProcessConflict
	}
	var effects int
	err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM process_actions WHERE workspace_id=? AND run_id=? AND iteration>? AND (lease_epoch>0 OR external_receipt IS NOT NULL OR status IN ('unknown','succeeded','failed'))", ws, item.Run, *item.Transition).Scan(&effects)
	if err != nil {
		return err
	}
	if effects != 0 || run.Revision != b.Target || run.Transition != *item.Transition+1 || run.Step != item.NewStep || run.Status != "waiting" {
		return ErrProcessConflict
	}
	current, err := currentProcessWait(ctx, tx, run)
	if err != nil {
		return err
	}
	if current.ID != *item.NewWait {
		return ErrProcessConflict
	}
	source, err := loadProcessVersion(ctx, tx, ws, b.Process, b.Source)
	if err != nil {
		return err
	}
	step, ok := source.Definition.Step(item.OldStep)
	if !ok {
		return ErrProcessConflict
	}
	var before json.RawMessage
	if err = tx.QueryRowContext(ctx, "SELECT before_input FROM process_migration_targets WHERE workspace_id=? AND migration_id=? AND run_id=?", ws, b.ID, run.ID).Scan(&before); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE process_waits SET status='migrated',winner_key=?,resolved_at=UTC_TIMESTAMP(6) WHERE workspace_id=? AND id=?", fmt.Sprintf("reverse:%d", b.ID), ws, current.ID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE process_tasks SET status='migrated',claim_rev=claim_rev+1 WHERE workspace_id=? AND wait_id=?", ws, current.ID); err != nil {
		return err
	}
	run.Input, run.Step, run.Revision = before, step.Key, b.Source
	run.Transition++
	if _, err = tx.ExecContext(ctx, "UPDATE process_runs SET migration_input=?,step_key=?,definition_rev=?,transition_rev=? WHERE workspace_id=? AND id=?", before, run.Step, run.Revision, run.Transition, ws, run.ID); err != nil {
		return err
	}
	if _, err = insertProcessWait(ctx, tx, &run, source.Definition, step, item.Deadline); err != nil {
		return err
	}
	if err = processEvent(ctx, tx, run, actor, "migration_reversed", key, map[string]any{"batch": b.ID, "original_deadline": item.Deadline.UTC().Format(time.RFC3339Nano)}); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "UPDATE process_migration_targets SET reversed_at=UTC_TIMESTAMP(6) WHERE workspace_id=? AND migration_id=? AND run_id=?", ws, b.ID, run.ID)
	return err
}
