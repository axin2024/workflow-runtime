package console

import (
	"encoding/json"
	"errors"
	"fmt"
	"github.com/axin2024/workflow-runtime/internal/connector"
	"github.com/axin2024/workflow-runtime/internal/store"
	"net/http"
	"strconv"
	"strings"
)

type connectorPage struct {
	Entries      []store.ConnectorCatalogEntry
	Registration *store.ConnectorRegistration
	Events       []store.ConnectorEventReceipt
	Pending      []store.ConnectorPendingAction
	Status       string
	Query        string
	Selected     int64
	Probe        *connector.Probe
}

func (s server) registerConnectorPages(mux *http.ServeMux) {
	mux.HandleFunc("GET /connector-catalog", s.protect(s.connectorCatalog))
	mux.HandleFunc("POST /connector-catalog", s.protect(s.registerConnector))
	mux.HandleFunc("POST /connector-catalog/{id}", s.protect(s.connectorChange))
	mux.HandleFunc("GET /connector-events", s.protect(s.connectorHistory))
	mux.HandleFunc("POST /process-actions/{id}/lookup", s.protect(s.connectorLookup))
}

func (s server) connectorCatalog(w http.ResponseWriter, r *http.Request, auth session) {
	if !requireRole(w, auth.CanManageConnectors()) {
		return
	}
	s.renderConnectorCatalog(w, r, auth, http.StatusOK, "", nil, nil)
}

func (s server) renderConnectorCatalog(w http.ResponseWriter, r *http.Request, auth session, status int, problem string, registration *store.ConnectorRegistration, probe *connector.Probe) {
	after, err := processNumber(r.URL.Query().Get("after"))
	if err != nil {
		s.processProblem(w, r, err)
		return
	}
	items, err := s.db.ConnectorCatalog(r.Context(), auth.Scope, int64(after))
	if err != nil {
		s.processProblem(w, r, err)
		return
	}
	data := page{Title: "连接器目录", Section: "connector-catalog", Auth: auth, Problem: problem,
		Connectors: &connectorPage{Entries: items, Registration: registration, Probe: probe}}
	if len(items) > 50 {
		data.Connectors.Entries = items[:50]
		data.Next = fmt.Sprintf("/connector-catalog?after=%d", items[49].ID)
	}
	s.render(w, status, data)
}

func (s server) registerConnector(w http.ResponseWriter, r *http.Request, auth session) {
	if !requireRole(w, auth.CanManageConnectors()) {
		return
	}
	spec := store.ConnectorSpec{Process: strings.TrimSpace(r.PostFormValue("process")), Key: strings.TrimSpace(r.PostFormValue("key")),
		Source: strings.TrimSpace(r.PostFormValue("source")), Target: strings.TrimSpace(r.PostFormValue("target")), CredentialRef: strings.TrimSpace(r.PostFormValue("credential_ref"))}
	if json.Unmarshal([]byte(r.PostFormValue("operations")), &spec.Operations) != nil || spec.Operations == nil {
		s.renderConnectorCatalog(w, r, auth, http.StatusUnprocessableEntity, "操作与允许字段须填写为 JSON 对象。", nil, nil)
		return
	}
	registration, err := s.db.RegisterConnector(r.Context(), auth.Scope, spec)
	if errors.Is(err, store.ErrInvalidProcess) || errors.Is(err, store.ErrProcessConflict) {
		s.renderConnectorCatalog(w, r, auth, http.StatusUnprocessableEntity, "请检查来源、目标地址、凭据引用和连接器键是否有效且唯一。", nil, nil)
		return
	}
	if err != nil {
		s.processProblem(w, r, err)
		return
	}
	s.renderConnectorCatalog(w, r, auth, http.StatusCreated, "", &registration, nil)
}

func (s server) connectorChange(w http.ResponseWriter, r *http.Request, auth session) {
	if !requireRole(w, auth.CanManageConnectors()) {
		return
	}
	id, ok := processConsoleID(w, r)
	if !ok {
		return
	}
	var err error
	switch r.PostFormValue("action") {
	case "probe":
		entry, err := s.db.ConnectorByID(r.Context(), auth.Scope, id)
		if err != nil {
			s.processProblem(w, r, err)
			return
		}
		probe := connector.NewAdapter().Probe(r.Context(), entry)
		s.renderConnectorCatalog(w, r, auth, http.StatusOK, "", nil, &probe)
		return
	case "enable", "disable":
		err = s.db.SetConnectorEnabled(r.Context(), auth.Scope, id, r.PostFormValue("action") == "enable")
	default:
		err = store.ErrInvalidProcess
	}
	if err != nil {
		s.processProblem(w, r, err)
		return
	}
	http.Redirect(w, r, "/connector-catalog", http.StatusSeeOther)
}

func (s server) connectorHistory(w http.ResponseWriter, r *http.Request, auth session) {
	if !requireRole(w, auth.CanOperate()) {
		return
	}
	filter := r.URL.Query()
	id, err := processNumber(filter.Get("connector"))
	if err != nil {
		s.processProblem(w, r, err)
		return
	}
	state, event := filter.Get("status"), strings.TrimSpace(filter.Get("event"))
	items, err := s.db.ConnectorEvents(r.Context(), auth.Scope, state, event, int64(id))
	if err != nil {
		s.processProblem(w, r, err)
		return
	}
	var pending []store.ConnectorPendingAction
	if event == "" && (state == "" || state == "blocked") {
		pending, err = s.db.ConnectorPendingActions(r.Context(), auth.Scope, int64(id))
		if err != nil {
			s.processProblem(w, r, err)
			return
		}
	}
	s.render(w, http.StatusOK, page{Title: "连接器事件", Section: "connector-events", Auth: auth,
		Connectors: &connectorPage{Events: items, Pending: pending, Status: state, Query: event, Selected: int64(id)}})
}

func (s server) connectorLookup(w http.ResponseWriter, r *http.Request, auth session) {
	if !requireRole(w, auth.CanOperate()) {
		return
	}
	id, ok := processConsoleID(w, r)
	if !ok {
		return
	}
	run, err := strconv.ParseInt(r.PostFormValue("run"), 10, 64)
	if err != nil || run < 1 {
		s.processProblem(w, r, store.ErrInvalidProcess)
		return
	}
	if err = s.db.ScheduleManagedLookup(r.Context(), auth.Scope, id, run); err != nil {
		s.processProblem(w, r, err)
		return
	}
	http.Redirect(w, r, fmt.Sprintf("/process-instances/%d#action-%d", run, id), http.StatusSeeOther)
}
