package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
)

type WaveRequest struct {
	Key     string    `json:"request_key"`
	Actor   string    `json:"actor"`
	Command string    `json:"command"`
	Targets []int64   `json:"targets"`
	At      time.Time `json:"at"`
}
type WaveAuditItem struct {
	ProcessMigrationItem
	History     []TrialFact `json:"steps_and_receipts"`
	Restoration string      `json:"restoration"`
}
type WaveAudit struct {
	Batch       int64           `json:"batch"`
	Source      int             `json:"source_revision"`
	Target      int             `json:"target_revision"`
	PreviewedBy string          `json:"previewed_by"`
	State       string          `json:"state"`
	Requests    []WaveRequest   `json:"requests"`
	Items       []WaveAuditItem `json:"instances"`
}

func (s *Store) ProcessWaveAudit(ctx context.Context, scope Scope, id, runID int64) (WaveAudit, error) {
	var out WaveAudit
	if scope.validate() != nil || id <= 0 || runID < 0 {
		return out, ErrInvalidProcess
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	ws, err := workspaceID(ctx, tx, scope.Workspace)
	if err != nil {
		return out, err
	}
	b, err := loadProcessMigration(ctx, tx, ws, id, false)
	if err != nil {
		return out, err
	}
	out = WaveAudit{Batch: id, Source: b.Source, Target: b.Target, PreviewedBy: b.PreviewBy, State: b.WaveState, Items: []WaveAuditItem{}, Requests: []WaveRequest{}}
	for _, item := range b.Items {
		if runID != 0 && item.Run != runID {
			continue
		}
		row := WaveAuditItem{ProcessMigrationItem: item, History: []TrialFact{}, Restoration: "not_migrated"}
		var sameProcess bool
		if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM process_runs WHERE workspace_id=? AND id=? AND process_id=?)", ws, item.Run, b.process).Scan(&sameProcess); err != nil {
			return out, err
		}
		if sameProcess {
			row.History, err = readTrialFacts(ctx, tx, ws, item.Run)
			if err != nil {
				return out, err
			}
			if item.State == "migrated" && b.Policy != nil {
				run, err := loadProcessRun(ctx, tx, ws, item.Run, false)
				if err != nil {
					return out, err
				}
				var effects bool
				if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM process_actions WHERE workspace_id=? AND run_id=? AND iteration>? AND (lease_epoch>0 OR external_receipt IS NOT NULL OR status IN ('unknown','succeeded','failed')))", ws, item.Run, item.Transition).Scan(&effects); err != nil {
					return out, err
				}
				switch {
				case item.Reversed != nil:
					row.Restoration = "restored"
				case effects:
					row.Restoration = "new_external_action"
				case b.Policy.Reverse[item.NewStep] != item.OldStep:
					row.Restoration = "no_reverse_mapping"
				case item.Transition == nil || run.Revision != b.Target || run.Transition != *item.Transition+1 || run.Status != "waiting":
					row.Restoration = "state_changed"
				default:
					row.Restoration = "available"
				}
			}
		}
		out.Items = append(out.Items, row)
	}
	if runID != 0 && len(out.Items) == 0 {
		return out, ErrNotFound
	}
	query := "SELECT request_key,actor,command,targets,created_at FROM process_migration_waves WHERE workspace_id=? AND migration_id=?"
	args := []any{ws, id}
	if runID != 0 {
		query += " AND (? MEMBER OF(targets) OR command IN ('stop','pause','resume'))"
		args = append(args, runID)
	}
	rows, err := tx.QueryContext(ctx, query+" ORDER BY created_at,request_key", args...)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var r WaveRequest
		var raw []byte
		if err = rows.Scan(&r.Key, &r.Actor, &r.Command, &raw, &r.At); err != nil {
			return out, err
		}
		if err = json.Unmarshal(raw, &r.Targets); err != nil {
			return out, err
		}
		out.Requests = append(out.Requests, r)
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	return out, tx.Commit()
}
