package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/axin2024/workflow-runtime/internal/store"
	"io"
	"net/http"
	"os"
	"time"
)

type Adapter struct{ client *http.Client }

func NewAdapter() *Adapter {
	return &Adapter{client: &http.Client{Timeout: 15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

func (a *Adapter) Lookup(ctx context.Context, entry store.ConnectorCatalogEntry, key string) store.ConnectorOperationResult {
	var out store.ConnectorOperationResult
	if !a.request(ctx, entry, http.MethodGet, "/operations/"+key, key, nil, &out) {
		return store.ConnectorOperationResult{}
	}
	return out
}

func (a *Adapter) Apply(ctx context.Context, entry store.ConnectorCatalogEntry, operation store.ConnectorOperation) store.ConnectorOperationResult {
	var out store.ConnectorOperationResult
	if !a.request(ctx, entry, http.MethodPost, "/operations", operation.Key, operation, &out) {
		return store.ConnectorOperationResult{}
	}
	return out
}

type Probe struct{ Handshake, Lookup bool }

func (a *Adapter) Probe(ctx context.Context, entry store.ConnectorCatalogEntry) Probe {
	var out Probe
	var readiness struct {
		Ready bool `json:"ready"`
	}
	attempt, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	out.Handshake = a.request(attempt, entry, http.MethodGet, "/healthz", "", nil, &readiness) && readiness.Ready
	if out.Handshake {
		result := a.Lookup(attempt, entry, "workflow-health-check")
		out.Lookup = result.Key == "workflow-health-check" && result.State == "not_applied" && result.Receipt == ""
	}
	return out
}

func (a *Adapter) request(ctx context.Context, entry store.ConnectorCatalogEntry, method, path, key string, value, target any) bool {
	secret := os.Getenv(entry.SecretVariable())
	if !entry.Enabled || len(secret) < 24 {
		return false
	}
	var body io.Reader
	if value != nil {
		raw, err := json.Marshal(value)
		if err != nil {
			return false
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, entry.Target+path, body)
	if err != nil {
		return false
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+secret)
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
		// Retry decisions use a lookup, including on a broken reused connection.
		req.GetBody = nil
	}
	response, err := a.client.Do(req)
	if err != nil {
		return false
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return false
	}
	const limit = 16 << 10
	raw, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	return err == nil && len(raw) <= limit && json.Unmarshal(raw, target) == nil
}
