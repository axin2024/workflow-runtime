package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/axin2024/workflow-runtime/internal/process"
)

const managedActor = "connector-dispatcher"

type ConnectorOperation struct {
	Key             string          `json:"operation_key"`
	Operation       string          `json:"operation"`
	Arguments       json.RawMessage `json:"arguments"`
	OriginalReceipt *string         `json:"original_receipt,omitempty"`
}

type ConnectorOperationResult struct {
	Key     string `json:"operation_key"`
	State   string `json:"state"`
	Receipt string `json:"receipt,omitempty"`
}

type ConnectorAdapter interface {
	Lookup(context.Context, ConnectorCatalogEntry, string) ConnectorOperationResult
	Apply(context.Context, ConnectorCatalogEntry, ConnectorOperation) ConnectorOperationResult
}

type managedCandidate struct {
	processActionCandidate
	status string
}

func (s *Store) DispatchManagedActions(ctx context.Context, adapter ConnectorAdapter, limit int) (int, error) {
	if limit < 1 || limit > 128 || adapter == nil {
		return 0, ErrInvalidProcess
	}
	rows, err := s.db.QueryContext(ctx, `SELECT a.workspace_id,a.run_id,a.id,a.status FROM process_actions a
		JOIN process_connector_catalog c ON c.workspace_id=a.workspace_id AND c.id=a.connector_id
		WHERE c.enabled AND a.status IN ('ready','unknown') AND a.connector_due<=UTC_TIMESTAMP(6) ORDER BY a.connector_due,a.id LIMIT ?`, limit)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var candidates []managedCandidate
	for rows.Next() {
		var candidate managedCandidate
		if err = rows.Scan(&candidate.workspace, &candidate.run, &candidate.action, &candidate.status); err != nil {
			return 0, err
		}
		candidates = append(candidates, candidate)
	}
	if err = rows.Err(); err != nil {
		return 0, err
	}
	if err = rows.Close(); err != nil {
		return 0, err
	}
	count := 0
	for _, candidate := range candidates {
		if err = ctx.Err(); err != nil {
			return count, err
		}
		var action ProcessAction
		if candidate.status == "ready" {
			action, err = s.claimProcessAction(ctx, candidate.processActionCandidate, managedActor, time.Minute, true)
		} else {
			action, err = s.reserveManagedLookup(ctx, candidate.processActionCandidate)
		}
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return count, err
		}
		result, reason, maxAttempts, err := s.dispatchManagedAction(ctx, adapter, candidate.processActionCandidate, action)
		if err != nil {
			return count, err
		}
		if err = s.recordManagedOutcome(ctx, candidate.processActionCandidate, action, result, reason, maxAttempts); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

func (s *Store) reserveManagedLookup(ctx context.Context, item processActionCandidate) (ProcessAction, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ProcessAction{}, err
	}
	defer tx.Rollback()
	// Scheduling is leased independently from the business action. Recovery only reads the provider.
	updated, err := tx.ExecContext(ctx, `UPDATE process_actions SET connector_due=TIMESTAMPADD(SECOND,45,UTC_TIMESTAMP(6))
		WHERE workspace_id=? AND id=? AND connector_id IS NOT NULL AND status='unknown' AND connector_due<=UTC_TIMESTAMP(6)`, item.workspace, item.action)
	if err != nil {
		return ProcessAction{}, err
	}
	count, err := updated.RowsAffected()
	if err != nil {
		return ProcessAction{}, err
	}
	if count == 0 {
		return ProcessAction{}, ErrNotFound
	}
	action, err := processActionByID(ctx, tx, item.workspace, item.action)
	if err != nil {
		return action, err
	}
	return action, tx.Commit()
}

func (s *Store) dispatchManagedAction(ctx context.Context, adapter ConnectorAdapter, item processActionCandidate, action ProcessAction) (ConnectorOperationResult, string, int, error) {
	var empty ConnectorOperationResult
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return empty, "", 0, err
	}
	defer tx.Rollback()
	entry, err := readCatalogEntry(tx.QueryRowContext(ctx, `SELECT `+catalogColumns+` FROM process_connector_catalog c
		WHERE c.workspace_id=? AND c.id=? FOR SHARE`, item.workspace, *action.ConnectorID))
	if err != nil {
		return empty, "", 0, err
	}
	if !entry.Enabled {
		return empty, "connector_disabled", 0, nil
	}
	var bindingRaw []byte
	if err = tx.QueryRowContext(ctx, `SELECT connector_binding FROM process_actions WHERE workspace_id=? AND id=?`, item.workspace, item.action).Scan(&bindingRaw); err != nil {
		return empty, "", 0, err
	}
	var binding process.ActionBinding
	if err = json.Unmarshal(bindingRaw, &binding); err != nil {
		return empty, "", 0, err
	}
	if !binding.Valid() || !entry.permits(action.Operation, binding.Arguments) {
		return empty, "operation_blocked", 0, nil
	}
	deadline := time.Duration(binding.Timeout) * time.Second
	lookup := func() ConnectorOperationResult {
		attempt, cancel := context.WithTimeout(ctx, deadline)
		defer cancel()
		return boundResult(action.Key, adapter.Lookup(attempt, entry, action.Key))
	}
	result := lookup()
	if action.Status != "leased" || result.State != "not_applied" || action.ConnectorAttempts >= binding.Attempts {
		return result, "", binding.Attempts, tx.Commit()
	}
	var source map[string]json.RawMessage
	if err = json.Unmarshal(action.Input, &source); err != nil {
		return empty, "", 0, err
	}
	arguments, _, err := mapConnectorFields(source, binding.Arguments)
	if err != nil {
		return empty, "required_argument_missing", binding.Attempts, nil
	}
	// Persist a reserved attempt before contacting the service so a terminated worker
	// cannot evade the configured retry cap. This does not release the connector lock.
	updated, err := s.db.ExecContext(ctx, `UPDATE process_actions SET connector_attempts=connector_attempts+1
		WHERE workspace_id=? AND id=? AND status='leased' AND lease_epoch=? AND lease_until>UTC_TIMESTAMP(6) AND connector_attempts<?`,
		item.workspace, item.action, action.Epoch, binding.Attempts)
	if err != nil {
		return empty, "", 0, err
	}
	count, err := updated.RowsAffected()
	if err != nil {
		return empty, "", 0, err
	}
	if count != 1 {
		return empty, "lease_changed", binding.Attempts, nil
	}
	attempt, cancel := context.WithTimeout(ctx, deadline)
	result = boundResult(action.Key, adapter.Apply(attempt, entry, ConnectorOperation{Key: action.Key, Operation: action.Operation, Arguments: arguments, OriginalReceipt: action.OriginalReceipt}))
	cancel()
	if result.State != "applied" && result.State != "rejected" {
		result = lookup()
	}
	return result, "", binding.Attempts, tx.Commit()
}

func boundResult(key string, result ConnectorOperationResult) ConnectorOperationResult {
	if result.Key != key {
		return ConnectorOperationResult{}
	}
	switch result.State {
	case "applied":
		if processReference.MatchString(result.Receipt) {
			return result
		}
	case "not_applied", "rejected":
		if result.Receipt == "" {
			return result
		}
	}
	return ConnectorOperationResult{}
}

func (s *Store) recordManagedOutcome(ctx context.Context, item processActionCandidate, claimed ProcessAction, result ConnectorOperationResult, reason string, maxAttempts int) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	run, err := loadProcessRun(ctx, tx, item.workspace, item.run, true)
	if err != nil {
		return err
	}
	action, err := processActionByID(ctx, tx, item.workspace, item.action)
	if err != nil {
		return err
	}
	if action.Status != claimed.Status || action.Epoch != claimed.Epoch || reason == "lease_changed" {
		return nil
	}
	if reason == "connector_disabled" {
		if action.Status == "leased" {
			_, err = tx.ExecContext(ctx, `UPDATE process_actions SET status='ready',leased_by=NULL,lease_until=NULL,connector_hold='' WHERE workspace_id=? AND id=?`, item.workspace, item.action)
			if err != nil {
				return err
			}
		}
		return tx.Commit()
	}
	if result.State == "not_applied" && action.ConnectorAttempts < maxAttempts {
		if err = retryManagedAction(ctx, tx, &run, action); err != nil {
			return err
		}
		return tx.Commit()
	}
	outcome := "unknown"
	switch {
	case result.State == "applied":
		outcome = "succeeded"
	case reason == "required_argument_missing" || result.State == "rejected" || (result.State == "not_applied" && action.ConnectorAttempts >= maxAttempts):
		outcome = "failed"
	}
	if reason == "" && outcome == "unknown" {
		reason = "lookup_unconfirmed"
	}
	if reason == "" && outcome == "failed" {
		reason = "retry_limit_or_rejected"
	}
	if outcome == "succeeded" {
		reason = ""
	}
	evidence, err := json.Marshal(map[string]any{"provider_state": result.State, "reason": reason, "attempts": action.ConnectorAttempts})
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE process_actions SET connector_hold=?,connector_due=TIMESTAMPADD(SECOND,5,UTC_TIMESTAMP(6)) WHERE workspace_id=? AND id=?`, reason, item.workspace, item.action)
	if err != nil {
		return err
	}
	if action.Status == "unknown" {
		if outcome == "succeeded" || (outcome == "failed" && action.Direction == "forward") {
			decision := "applied"
			if outcome == "failed" {
				decision = "not_applied"
			}
			err = applyActionResolution(ctx, tx, &run, action, managedActor, action.Key, ProcessActionResolution{Key: action.Key, Decision: decision, Receipt: result.Receipt, Evidence: evidence, Reason: "provider lookup"})
		}
	} else {
		err = applyActionReport(ctx, tx, &run, action, managedActor, action.Key, ProcessActionReport{Epoch: action.Epoch, Outcome: outcome, Receipt: result.Receipt, Evidence: evidence})
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

func retryManagedAction(ctx context.Context, tx *sql.Tx, run *ProcessRun, action ProcessAction) error {
	cancellation, err := processCancellationByRun(ctx, tx, *run)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if cancellation.Status != "" && action.Direction == "forward" {
		evidence := json.RawMessage(`{"provider_state":"not_applied","reason":"cancelled_before_retry"}`)
		if action.Status == "unknown" {
			return applyActionResolution(ctx, tx, run, action, managedActor, action.Key, ProcessActionResolution{Key: action.Key, Decision: "not_applied", Evidence: evidence, Reason: "provider confirmed absent during cancellation"})
		}
		return applyActionReport(ctx, tx, run, action, managedActor, action.Key, ProcessActionReport{Epoch: action.Epoch, Outcome: "failed", Evidence: evidence})
	}
	_, err = tx.ExecContext(ctx, `UPDATE process_actions SET status='ready',leased_by=NULL,lease_until=NULL,connector_hold='retry_confirmed_absent',
		connector_due=TIMESTAMPADD(SECOND,1,UTC_TIMESTAMP(6)),resolution_owner=NULL WHERE workspace_id=? AND id=?`, run.workspace, action.ID)
	if err != nil {
		return err
	}
	if action.Status == "unknown" {
		if cancellation.Status == "reconcile" {
			_, err = tx.ExecContext(ctx, `UPDATE process_cancellations SET status='waiting' WHERE workspace_id=? AND run_id=?`, run.workspace, run.ID)
			if err == nil && !terminalProcessStatus(cancellation.InitialStatus) {
				err = updateProcessStatus(ctx, tx, run, "cancelling")
			}
		} else if cancellation.Status == "" {
			err = updateProcessStatus(ctx, tx, run, "running")
		}
		if err != nil {
			return err
		}
	}
	return processEvent(ctx, tx, *run, managedActor, "connector_retry", action.Key, map[string]any{"action_id": action.ID, "operation_key": action.Key, "attempts": action.ConnectorAttempts, "provider_state": "not_applied"})
}

func (s *Store) ScheduleManagedLookup(ctx context.Context, scope Scope, id, run int64) error {
	if scope.validate() != nil || id < 1 || run < 1 {
		return ErrInvalidProcess
	}
	result, err := s.db.ExecContext(ctx, `UPDATE process_actions a JOIN workspaces w ON w.id=a.workspace_id SET a.connector_due=UTC_TIMESTAMP(6)
		WHERE w.workspace_key=? AND a.id=? AND a.run_id=? AND a.connector_id IS NOT NULL AND a.status='unknown'`, scope.Workspace, id, run)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return fmt.Errorf("no unresolved connector action: %w", ErrNotFound)
	}
	return nil
}

type ConnectorPendingAction struct {
	Run       int64
	ID        int64
	Process   string
	Connector string
	Key       string
	Operation string
	Reason    string
}

func (s *Store) ConnectorPendingActions(ctx context.Context, scope Scope, connector int64) ([]ConnectorPendingAction, error) {
	if scope.validate() != nil || connector < 0 {
		return nil, ErrInvalidProcess
	}
	rows, err := s.db.QueryContext(ctx, `SELECT a.run_id,a.id,c.process_key,c.connector_key,a.operation_key,a.operation_name,
		IF(NOT c.enabled,'connector_disabled',COALESCE(NULLIF(a.connector_hold,''),'lookup_unconfirmed'))
		FROM process_actions a JOIN process_connector_catalog c ON c.workspace_id=a.workspace_id AND c.id=a.connector_id
		JOIN workspaces w ON w.id=a.workspace_id
		WHERE w.workspace_key=? AND (?=0 OR c.id=?) AND (a.status='unknown' OR (a.status='ready' AND NOT c.enabled))
		ORDER BY a.id DESC LIMIT 100`, scope.Workspace, connector, connector)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var actions []ConnectorPendingAction
	for rows.Next() {
		var a ConnectorPendingAction
		if err = rows.Scan(&a.Run, &a.ID, &a.Process, &a.Connector, &a.Key, &a.Operation, &a.Reason); err != nil {
			return nil, err
		}
		actions = append(actions, a)
	}
	return actions, rows.Err()
}
