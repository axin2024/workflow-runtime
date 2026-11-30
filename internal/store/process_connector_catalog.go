package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"path"
	"slices"
	"strings"

	"github.com/axin2024/workflow-runtime/internal/process"
	"github.com/go-sql-driver/mysql"
)

type ConnectorSpec struct {
	Process       string              `json:"process"`
	Key           string              `json:"key"`
	Source        string              `json:"source"`
	Target        string              `json:"target"`
	CredentialRef string              `json:"credential_ref"`
	Operations    map[string][]string `json:"operations"`
}

type ConnectorCatalogEntry struct {
	ConnectorSpec
	ID        int64  `json:"connector_id"`
	Enabled   bool   `json:"enabled"`
	Owner     string `json:"owner"`
	Workspace string `json:"workspace"`
}

func (c ConnectorCatalogEntry) SecretVariable() string {
	identity := strings.Join([]string{c.Workspace, c.Process, c.Key, c.CredentialRef, c.Target}, "\x00")
	return fmt.Sprintf("WORKFLOW_CONNECTOR_SECRET_%x", sha256.Sum256([]byte(identity)))
}

type ConnectorRegistration struct {
	ConnectorCatalogEntry
	Token string `json:"intake_token"`
}

func validConnectorTarget(value string) bool {
	u, err := url.Parse(value)
	if err != nil || len(value) > 512 || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawPath != "" {
		return false
	}
	if base := strings.TrimRight(u.Path, "/"); base != "" && (path.Clean(base) != base || strings.Contains(base, "\\")) {
		return false
	}
	if u.Scheme == "https" {
		return true
	}
	ip := net.ParseIP(u.Hostname())
	return u.Scheme == "http" && ip != nil && ip.IsLoopback()
}

func (c ConnectorSpec) valid() bool {
	if !process.ValidKey(c.Key) || !process.ValidKey(c.Process) || !process.ValidKey(c.Source) ||
		!validConnectorTarget(c.Target) || !process.ValidKey(c.CredentialRef) || strings.Contains(c.CredentialRef, "-") || len(c.Operations) > 32 {
		return false
	}
	for operation, fields := range c.Operations {
		if !process.ValidKey(operation) || len(fields) > 24 {
			return false
		}
		seen := make(map[string]bool, len(fields))
		for _, field := range fields {
			if !process.ValidKey(field) || seen[field] {
				return false
			}
			seen[field] = true
		}
	}
	return true
}

const catalogColumns = `c.id,c.process_key,c.connector_key,c.source_key,c.target_url,c.credential_ref,c.operations,c.enabled,c.owner,
	(SELECT workspace_key FROM workspaces WHERE id=c.workspace_id)`

func readCatalogEntry(row interface{ Scan(...any) error }) (ConnectorCatalogEntry, error) {
	var entry ConnectorCatalogEntry
	var ops []byte
	err := row.Scan(&entry.ID, &entry.Process, &entry.Key, &entry.Source, &entry.Target, &entry.CredentialRef, &ops, &entry.Enabled, &entry.Owner, &entry.Workspace)
	if errors.Is(err, sql.ErrNoRows) {
		return entry, ErrNotFound
	}
	if err == nil {
		err = json.Unmarshal(ops, &entry.Operations)
	}
	return entry, err
}

func (s *Store) RegisterConnector(ctx context.Context, scope Scope, spec ConnectorSpec) (ConnectorRegistration, error) {
	if scope.validate() != nil || !spec.valid() {
		return ConnectorRegistration{}, ErrInvalidProcess
	}
	if spec.Operations == nil {
		spec.Operations = map[string][]string{}
	}
	ops, err := json.Marshal(spec.Operations)
	if err != nil {
		return ConnectorRegistration{}, err
	}
	workspace, err := workspaceID(ctx, s.db, scope.Workspace)
	if err != nil {
		return ConnectorRegistration{}, err
	}
	token, digest := newToken()
	result, err := s.db.ExecContext(ctx, `INSERT INTO process_connector_catalog
		(workspace_id,process_key,connector_key,source_key,target_url,credential_ref,owner,operations,token_digest) VALUES (?,?,?,?,?,?,?,?,?)`,
		workspace, spec.Process, spec.Key, spec.Source, strings.TrimRight(spec.Target, "/"), spec.CredentialRef, scope.Actor, ops, digest[:])
	var databaseError *mysql.MySQLError
	if errors.As(err, &databaseError) && databaseError.Number == 1062 {
		return ConnectorRegistration{}, ErrProcessConflict
	}
	if err != nil {
		return ConnectorRegistration{}, err
	}
	id, err := result.LastInsertId()
	spec.Target = strings.TrimRight(spec.Target, "/")
	return ConnectorRegistration{ConnectorCatalogEntry{ConnectorSpec: spec, ID: id, Enabled: true, Owner: scope.Actor, Workspace: scope.Workspace}, token}, err
}

func (s *Store) ConnectorCatalog(ctx context.Context, scope Scope, after int64) ([]ConnectorCatalogEntry, error) {
	if scope.validate() != nil || after < 0 {
		return nil, ErrInvalidProcess
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+catalogColumns+` FROM process_connector_catalog c JOIN workspaces w ON w.id=c.workspace_id
		WHERE w.workspace_key=? AND c.id>? ORDER BY c.id LIMIT 51`, scope.Workspace, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	entries := []ConnectorCatalogEntry{}
	for rows.Next() {
		entry, err := readCatalogEntry(rows)
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, rows.Err()
}

func (s *Store) SetConnectorEnabled(ctx context.Context, scope Scope, id int64, enabled bool) error {
	if scope.validate() != nil || id < 1 {
		return ErrInvalidProcess
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	entry, err := readCatalogEntry(tx.QueryRowContext(ctx, `SELECT `+catalogColumns+` FROM process_connector_catalog c JOIN workspaces w ON w.id=c.workspace_id
		WHERE w.workspace_key=? AND c.id=? FOR UPDATE OF c`, scope.Workspace, id))
	if err != nil {
		return err
	}
	if entry.Enabled != enabled {
		if _, err := tx.ExecContext(ctx, `UPDATE process_connector_catalog SET enabled=? WHERE id=?`, enabled, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func loadConnectorForProcess(ctx context.Context, tx *sql.Tx, workspace int64, processKey, key string) (ConnectorCatalogEntry, error) {
	return readCatalogEntry(tx.QueryRowContext(ctx, `SELECT `+catalogColumns+` FROM process_connector_catalog c
		WHERE c.workspace_id=? AND c.process_key=? AND c.connector_key=?`, workspace, processKey, key))
}

func (s *Store) ConnectorByID(ctx context.Context, scope Scope, id int64) (ConnectorCatalogEntry, error) {
	if scope.validate() != nil || id < 1 {
		return ConnectorCatalogEntry{}, ErrInvalidProcess
	}
	return readCatalogEntry(s.db.QueryRowContext(ctx, `SELECT `+catalogColumns+` FROM process_connector_catalog c JOIN workspaces w ON w.id=c.workspace_id
		WHERE w.workspace_key=? AND c.id=?`, scope.Workspace, id))
}

func validateProcessConnectorBindings(ctx context.Context, tx *sql.Tx, workspace int64, processKey string, definition process.Definition) ([]process.Diagnostic, error) {
	var diagnostics []process.Diagnostic
	for index, item := range definition.Events {
		entry, err := loadConnectorForProcess(ctx, tx, workspace, processKey, item.Connector)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return nil, err
		}
		if !entry.Enabled {
			diagnostics = append(diagnostics, process.Diagnostic{Path: fmt.Sprintf("events[%d].connector", index), Code: "connector_unavailable"})
		}
	}
	for index, step := range definition.Steps {
		if step.Connector == nil {
			continue
		}
		entry, err := loadConnectorForProcess(ctx, tx, workspace, processKey, step.Connector.Key)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return nil, err
		}
		if !entry.Enabled || !entry.permits(step.Operation, step.Connector.Arguments) ||
			(step.Compensation != "" && !entry.permits(step.Compensation, step.Connector.Arguments)) {
			diagnostics = append(diagnostics, process.Diagnostic{Path: fmt.Sprintf("steps[%d].connector", index), Code: "connector_operation_not_allowed"})
		}
	}
	return diagnostics, nil
}

func (c ConnectorCatalogEntry) permits(operation string, fields map[string]string) bool {
	allowed, ok := c.Operations[operation]
	if !ok {
		return false
	}
	for field := range fields {
		if !slices.Contains(allowed, field) {
			return false
		}
	}
	return true
}
