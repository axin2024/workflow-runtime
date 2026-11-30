package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/axin2024/workflow-runtime/internal/process"
)

type ConnectorEventInput struct {
	Event   string          `json:"event_id"`
	Source  string          `json:"source"`
	Type    string          `json:"type"`
	Run     int64           `json:"run_id,omitempty"`
	Payload json.RawMessage `json:"payload"`
}

type ConnectorEventReceipt struct {
	Event         string    `json:"event_id"`
	Connector     int64     `json:"connector_id"`
	ConnectorKey  string    `json:"connector"`
	Process       string    `json:"process"`
	Source        string    `json:"source"`
	Type          string    `json:"type"`
	State         string    `json:"state"`
	Detail        string    `json:"detail"`
	Revision      *int      `json:"definition_rev,omitempty"`
	Run           *int64    `json:"run_id,omitempty"`
	Fields        []string  `json:"mapped_fields"`
	Deliveries    int       `json:"deliveries"`
	Conflicts     int       `json:"conflicts"`
	Received      time.Time `json:"received_at"`
	Signal        *string   `json:"signal_event,omitempty"`
	SignalOutcome *string   `json:"signal_outcome,omitempty"`
	digest        []byte
}

const connectorEventQuery = `SELECT e.event_key,e.connector_id,c.connector_key,c.process_key,e.source_key,e.event_type,e.state,e.detail,
	e.revision,e.run_id,e.mapped_fields,e.deliveries,e.conflicts,e.received_at,e.signal_event,
	IF(s.outcome='waiting_for_match' AND s.expires_at<=UTC_TIMESTAMP(6),'expired',s.outcome),e.digest
	FROM process_connector_events e JOIN process_connector_catalog c ON c.workspace_id=e.workspace_id AND c.id=e.connector_id
	LEFT JOIN process_signals s ON s.workspace_id=e.workspace_id AND s.run_id=e.run_id AND s.event_key=e.signal_event`

func readConnectorEvent(row interface{ Scan(...any) error }) (ConnectorEventReceipt, error) {
	var out ConnectorEventReceipt
	var fields []byte
	err := row.Scan(&out.Event, &out.Connector, &out.ConnectorKey, &out.Process, &out.Source, &out.Type, &out.State, &out.Detail,
		&out.Revision, &out.Run, &fields, &out.Deliveries, &out.Conflicts, &out.Received, &out.Signal, &out.SignalOutcome, &out.digest)
	if errors.Is(err, sql.ErrNoRows) {
		return out, ErrNotFound
	}
	if err == nil {
		err = json.Unmarshal(fields, &out.Fields)
	}
	return out, err
}

func (s *Store) connectorEventIdentity(ctx context.Context, token string) (int64, int64, string, error) {
	var workspace, connector int64
	var name string
	digest, err := consoleDigest(token)
	if err != nil {
		return 0, 0, "", ErrConnectorUnauthorized
	}
	err = s.db.QueryRowContext(ctx, `SELECT c.workspace_id,c.id,w.workspace_key FROM process_connector_catalog c JOIN workspaces w ON w.id=c.workspace_id
		WHERE c.token_digest=?`, digest[:]).Scan(&workspace, &connector, &name)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrConnectorUnauthorized
	}
	return workspace, connector, name, err
}

func (s *Store) ReceiveConnectorEvent(ctx context.Context, token string, input ConnectorEventInput) (ConnectorEventReceipt, error) {
	var out ConnectorEventReceipt
	workspace, connector, name, err := s.connectorEventIdentity(ctx, token)
	if err != nil {
		return out, err
	}
	if !processReference.MatchString(input.Event) || !process.ValidKey(input.Source) || !process.ValidKey(input.Type) || input.Run < 0 {
		return out, ErrInvalidProcess
	}
	payload, payloadErr := processObject(input.Payload)
	if payloadErr == nil {
		input.Payload = payload
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return out, ErrInvalidProcess
	}
	digest := sha256.Sum256(raw)
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	if _, err = processIntakeWorkspace(ctx, tx, name, false); err != nil {
		return out, err
	}
	entry, err := readCatalogEntry(tx.QueryRowContext(ctx, `SELECT `+catalogColumns+` FROM process_connector_catalog c
		WHERE c.workspace_id=? AND c.id=? FOR SHARE`, workspace, connector))
	if err != nil {
		return out, err
	}
	// Serialize duplicate deliveries on the event row. A shared catalog lock
	// prevents disable during processing without blocking action foreign keys.
	_, err = tx.ExecContext(ctx, `INSERT INTO process_connector_events
		(workspace_id,connector_id,event_key,source_key,event_type,digest,state,detail,mapped_fields)
		VALUES (?,?,?,?,?,?,'blocked','receiving',JSON_ARRAY()) ON DUPLICATE KEY UPDATE deliveries=deliveries`,
		workspace, connector, input.Event, input.Source, input.Type, digest[:])
	if err != nil {
		return out, err
	}
	query := connectorEventQuery + ` WHERE e.workspace_id=? AND e.connector_id=? AND e.event_key=?`
	prior, err := readConnectorEvent(tx.QueryRowContext(ctx, query, workspace, connector, input.Event))
	if err != nil {
		return out, err
	}
	if prior.Detail != "receiving" {
		conflict := !bytes.Equal(digest[:], prior.digest)
		if _, err = tx.ExecContext(ctx, `UPDATE process_connector_events SET deliveries=deliveries+1,conflicts=conflicts+?
			WHERE workspace_id=? AND connector_id=? AND event_key=?`, conflict, workspace, connector, input.Event); err != nil {
			return out, err
		}
		prior.Deliveries++
		if conflict {
			prior.Conflicts++
		}
		if err = tx.Commit(); err == nil && conflict {
			err = ErrProcessConflict
		}
		return prior, err
	}
	out.Fields = []string{}
	switch {
	case input.Source != entry.Source:
		out.State, out.Detail = "invalid", "source_not_allowed"
	case payloadErr != nil:
		out.State, out.Detail = "invalid", "payload_not_object"
	case !entry.Enabled:
		out.State, out.Detail = "blocked", "connector_disabled"
	default:
		if err = matchConnectorEvent(ctx, tx, workspace, name, entry, input, &out); err != nil {
			return ConnectorEventReceipt{}, err
		}
	}
	fields, err := json.Marshal(out.Fields)
	if err != nil {
		return out, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE process_connector_events SET state=?,detail=?,revision=?,run_id=?,mapped_fields=?,signal_event=?
		WHERE workspace_id=? AND connector_id=? AND event_key=?`, out.State, out.Detail, out.Revision, out.Run, fields, out.Signal,
		workspace, connector, input.Event)
	if err != nil {
		return out, err
	}
	out, err = readConnectorEvent(tx.QueryRowContext(ctx, query, workspace, connector, input.Event))
	if err != nil {
		return out, err
	}
	return out, tx.Commit()
}

func matchConnectorEvent(ctx context.Context, tx *sql.Tx, workspace int64, workspaceKey string, entry ConnectorCatalogEntry, input ConnectorEventInput, out *ConnectorEventReceipt) error {
	var source map[string]json.RawMessage
	if err := json.Unmarshal(input.Payload, &source); err != nil {
		return err
	}
	var run ProcessRun
	version, err := loadProcessVersion(ctx, tx, workspace, entry.Process, 0)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	lookup := findEventMapping(version.Definition, entry.Key, input.Type)
	if input.Run != 0 {
		run, err = loadProcessRun(ctx, tx, workspace, input.Run, true)
	} else if lookup.Signal != "" || lookup.EventType == "" {
		ids, queryErr := connectorSignalCandidates(ctx, tx, workspace, entry, input)
		if queryErr != nil {
			return queryErr
		}
		if len(ids) == 2 {
			out.State, out.Detail = "blocked", "multiple_business_matches"
			return nil
		}
		if len(ids) == 1 {
			run, err = loadProcessRun(ctx, tx, workspace, ids[0], true)
		}
	}
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if input.Run != 0 && (run.ID == 0 || run.Key != entry.Process) {
		out.State, out.Detail = "unmatched", "run_not_found"
		return nil
	}
	if run.ID != 0 {
		version, err = loadProcessVersion(ctx, tx, workspace, entry.Process, run.Revision)
		if err != nil {
			return err
		}
	}
	mapping := findEventMapping(version.Definition, entry.Key, input.Type)
	if mapping.EventType == "" || (input.Run != 0 && mapping.Signal == "") {
		out.State, out.Detail = "unmatched", "mapping_not_found"
		return nil
	}
	out.Revision = &version.Revision
	var business string
	if json.Unmarshal(source[mapping.Business], &business) != nil || !processReference.MatchString(business) || strings.HasPrefix(business, "child:") {
		out.State, out.Detail = "invalid", "business_field_invalid"
		return nil
	}
	args, fields, err := mapConnectorFields(source, mapping.Fields)
	if err != nil {
		out.State, out.Detail = "invalid", "required_field_missing"
		return nil
	}
	out.Fields = fields
	if mapping.Signal != "" {
		if run.ID == 0 || run.Business != business {
			out.State, out.Detail = "unmatched", "run_not_found"
			return nil
		}
		return deliverConnectorSignal(ctx, tx, entry, run, input.Event, mapping.Signal, args, out)
	}
	intake, err := readProcessIntake(ctx, tx, workspace, workspaceKey)
	if err != nil {
		return err
	}
	if intake.Paused {
		out.State, out.Detail = "blocked", "intake_paused"
		return nil
	}
	run, err = startProcessInTx(ctx, tx, workspace, entry.Owner, entry.Process, version.Revision, business, args)
	if errors.Is(err, ErrProcessConflict) {
		out.State, out.Detail = "blocked", "business_key_conflict"
		return nil
	}
	if err != nil {
		return err
	}
	out.Run, out.State, out.Detail = &run.ID, "triggered", "run_stored"
	return processEvent(ctx, tx, run, entry.Owner, "connector_event", input.Event, map[string]any{"connector_id": entry.ID, "event_id": input.Event, "revision": version.Revision, "mapped_fields": fields})
}

func connectorSignalCandidates(ctx context.Context, tx *sql.Tx, workspace int64, entry ConnectorCatalogEntry, input ConnectorEventInput) ([]int64, error) {
	rows, err := tx.QueryContext(ctx, `SELECT r.id
		FROM process_names n JOIN process_definitions d ON d.workspace_id=n.workspace_id AND d.process_id=n.id
		JOIN JSON_TABLE(d.definition,'$.events[*]' COLUMNS (
			connector_key VARCHAR(64) PATH '$.connector', event_kind VARCHAR(64) PATH '$.type',
			signal_kind VARCHAR(64) PATH '$.signal', business_field VARCHAR(64) PATH '$.business_field'
		)) AS m
		JOIN process_runs r ON r.workspace_id=d.workspace_id AND r.process_id=d.process_id AND r.definition_rev=d.revision
			AND r.business_key=CONVERT(JSON_UNQUOTE(JSON_EXTRACT(?,CONCAT('$."',m.business_field,'"'))) USING ascii) COLLATE ascii_bin
		WHERE n.workspace_id=? AND n.process_key=? AND m.connector_key=? AND m.event_kind=? AND m.signal_kind IS NOT NULL
		LIMIT 2`, string(input.Payload), workspace, entry.Process, entry.Key, input.Type)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func findEventMapping(def process.Definition, connector, kind string) process.EventMapping {
	for _, item := range def.Events {
		if item.Connector == connector && item.EventType == kind {
			return item
		}
	}
	return process.EventMapping{}
}

func mapConnectorFields(source map[string]json.RawMessage, mapping map[string]string) (json.RawMessage, []string, error) {
	values := make(map[string]json.RawMessage, len(mapping))
	fields := make([]string, 0, len(mapping))
	for target, input := range mapping {
		value, exists := source[input]
		if !exists || bytes.Equal(value, []byte("null")) {
			return nil, nil, ErrInvalidProcess
		}
		values[target] = value
		fields = append(fields, target)
	}
	slices.Sort(fields)
	raw, err := json.Marshal(values)
	return raw, fields, err
}

func deliverConnectorSignal(ctx context.Context, tx *sql.Tx, entry ConnectorCatalogEntry, run ProcessRun, event, kind string, payload json.RawMessage, out *ConnectorEventReceipt) error {
	key := fmt.Sprintf("sig-%x", sha256.Sum256(fmt.Appendf(nil, "%d:%s", entry.ID, event)))
	input := ProcessSignalInput{Event: key, Correlation: run.Business, Kind: kind, Payload: payload}
	raw, err := json.Marshal(input)
	if err != nil {
		return err
	}
	_, err = submitProcessSignalInTx(ctx, tx, run, entry.Owner, key, input, sha256.Sum256(raw))
	if errors.Is(err, errStoredSignalConflict) {
		out.State, out.Detail = "blocked", "signal_conflict"
		return nil
	}
	if err != nil {
		return err
	}
	out.Run, out.Signal, out.State, out.Detail = &run.ID, &key, "signaled", "signal_stored"
	return processEvent(ctx, tx, run, entry.Owner, "connector_event", event, map[string]any{"connector_id": entry.ID, "signal_event": key, "mapped_fields": out.Fields})
}

func (s *Store) ConnectorEventByToken(ctx context.Context, token, event string) (ConnectorEventReceipt, error) {
	workspace, connector, _, err := s.connectorEventIdentity(ctx, token)
	if err != nil {
		return ConnectorEventReceipt{}, err
	}
	if !processReference.MatchString(event) {
		return ConnectorEventReceipt{}, ErrInvalidProcess
	}
	return readConnectorEvent(s.db.QueryRowContext(ctx, connectorEventQuery+` WHERE e.workspace_id=? AND e.connector_id=? AND e.event_key=?`, workspace, connector, event))
}

func (s *Store) ConnectorEvents(ctx context.Context, scope Scope, state, event string, connector int64) ([]ConnectorEventReceipt, error) {
	if scope.validate() != nil || connector < 0 || (event != "" && !processReference.MatchString(event)) ||
		!slices.Contains([]string{"", "unmatched", "invalid", "blocked", "triggered", "signaled", "duplicate", "conflict"}, state) {
		return nil, ErrInvalidProcess
	}
	workspace, err := workspaceID(ctx, s.db, scope.Workspace)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, connectorEventQuery+` WHERE e.workspace_id=? AND (?=0 OR e.connector_id=?) AND (?='' OR e.event_key=?)
		AND (?='' OR e.state=? OR (?='duplicate' AND e.deliveries-e.conflicts>1) OR (?='conflict' AND e.conflicts>0))
		ORDER BY e.received_at DESC,e.connector_id,e.event_key LIMIT 100`, workspace, connector, connector, event, event, state, state, state, state)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []ConnectorEventReceipt{}
	for rows.Next() {
		item, err := readConnectorEvent(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}
