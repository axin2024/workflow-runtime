package console

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/axin2024/workflow-runtime/internal/store"
)

func (s server) processSignalSubmit(w http.ResponseWriter, r *http.Request, auth session) {
	if !requireRole(w, auth.CanOperate()) {
		return
	}
	id, ok := processConsoleID(w, r)
	if !ok {
		return
	}
	input := store.ProcessSignalInput{Event: r.PostFormValue("event"), Correlation: r.PostFormValue("correlation"), Kind: r.PostFormValue("kind"), Payload: json.RawMessage(r.PostFormValue("payload"))}
	if _, err := s.db.SubmitProcessSignal(r.Context(), auth.Scope, id, r.PostFormValue("request"), input); err != nil {
		s.processProblem(w, r, err)
		return
	}
	redirectProcessInstance(w, r, id)
}

func (s server) processTrialEditor(w http.ResponseWriter, r *http.Request, auth session) {
	if !requireRole(w, auth.CanAuthor()) {
		return
	}
	data := processScreen(auth, "历史样本试跑", "process-trial-editor")
	recent, err := s.db.RecentProcessCollections(r.Context(), auth.Scope, true)
	if err != nil {
		s.processProblem(w, r, err)
		return
	}
	data.Processes.Collections = recent
	s.render(w, 200, data)
}
func (s server) processTrialFreeze(w http.ResponseWriter, r *http.Request, auth session) {
	if !requireRole(w, auth.CanAuthor()) {
		return
	}
	f := store.TrialFilter{Process: strings.TrimSpace(r.PostFormValue("process")), Status: r.PostFormValue("status"), Step: strings.TrimSpace(r.PostFormValue("step")), Redact: splitProcessItems(r.PostFormValue("redact"))}
	var err error
	f.Source, err = processNumber(r.PostFormValue("source"))
	if err != nil {
		s.processProblem(w, r, err)
		return
	}
	f.Target, err = processNumber(r.PostFormValue("target"))
	if err != nil {
		s.processProblem(w, r, err)
		return
	}
	f.Limit, err = processNumber(r.PostFormValue("limit"))
	if err != nil {
		s.processProblem(w, r, err)
		return
	}
	id, err := s.db.FreezeProcessTrial(r.Context(), auth.Scope, r.PostFormValue("request"), f)
	if err != nil {
		s.processProblem(w, r, err)
		return
	}
	http.Redirect(w, r, fmt.Sprintf("/process-trials/%d", id), http.StatusSeeOther)
}
func (s server) processTrialDetail(w http.ResponseWriter, r *http.Request, auth session) {
	if !requireRole(w, auth.CanAuthor()) {
		return
	}
	id, ok := processConsoleID(w, r)
	if !ok {
		return
	}
	trial, err := s.db.ProcessTrial(r.Context(), auth.Scope, id)
	if err != nil {
		s.processProblem(w, r, err)
		return
	}
	data := processScreen(auth, "历史样本对照", "process-trial")
	data.Processes.Trial = &trial
	s.render(w, 200, data)
}
func splitProcessItems(raw string) []string {
	return strings.FieldsFunc(raw, func(c rune) bool { return strings.ContainsRune(",， \t\r\n", c) })
}
func (s server) processWave(w http.ResponseWriter, r *http.Request, auth session) {
	if !requireRole(w, auth.CanOperate()) {
		return
	}
	id, ok := processConsoleID(w, r)
	if !ok {
		return
	}
	var runs []int64
	for _, v := range splitProcessItems(r.PostFormValue("runs")) {
		run, err := strconv.ParseInt(v, 10, 64)
		if err != nil || run <= 0 {
			s.processProblem(w, r, store.ErrInvalidProcess)
			return
		}
		runs = append(runs, run)
	}
	_, err := s.db.MigrationWave(r.Context(), auth.Scope, id, r.PostFormValue("request"), r.PostFormValue("command"), runs)
	if err != nil {
		s.processProblem(w, r, err)
		return
	}
	http.Redirect(w, r, fmt.Sprintf("/process-migrations/%d", id), http.StatusSeeOther)
}
func (s server) processWaveExport(w http.ResponseWriter, r *http.Request, auth session) {
	if !requireRole(w, auth.CanOperate()) {
		return
	}
	id, ok := processConsoleID(w, r)
	if !ok {
		return
	}
	var run int64
	if target := r.URL.Query().Get("run"); target != "" {
		var err error
		run, err = strconv.ParseInt(target, 10, 64)
		if err != nil || run <= 0 {
			s.processProblem(w, r, store.ErrInvalidProcess)
			return
		}
	}
	report, err := s.db.ProcessWaveAudit(r.Context(), auth.Scope, id, run)
	if err != nil {
		s.processProblem(w, r, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="migration-%d.json"`, id))
	_ = json.NewEncoder(w).Encode(report)
}
