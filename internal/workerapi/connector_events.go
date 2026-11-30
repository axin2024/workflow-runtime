package workerapi

import (
	"context"
	"errors"
	"github.com/axin2024/workflow-runtime/internal/store"
	"log"
	"net/http"
	"net/url"
	"strings"
)

type eventConnectorBackend interface {
	ReceiveConnectorEvent(context.Context, string, store.ConnectorEventInput) (store.ConnectorEventReceipt, error)
	ConnectorEventByToken(context.Context, string, string) (store.ConnectorEventReceipt, error)
}

func registerConnectorEvents(mux *http.ServeMux, backend eventConnectorBackend, logger *log.Logger) {
	const path = "/connector-events"
	register := func(pattern string, fn func(http.ResponseWriter, *http.Request, string) error) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			parts := strings.Fields(r.Header.Get("Authorization"))
			if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
				writeProcessConnectorError(w, store.ErrConnectorUnauthorized, logger)
				return
			}
			if err := fn(w, r, parts[1]); err != nil {
				writeProcessConnectorError(w, err, logger)
			}
		})
	}
	register("POST "+path, func(w http.ResponseWriter, r *http.Request, token string) error {
		var input store.ConnectorEventInput
		if err := decodeProcessRequest(w, r, &input); err != nil {
			return err
		}
		out, err := backend.ReceiveConnectorEvent(r.Context(), token, input)
		if err != nil && !errors.Is(err, store.ErrProcessConflict) {
			return err
		}
		code := http.StatusAccepted
		switch {
		case errors.Is(err, store.ErrProcessConflict):
			code = http.StatusConflict
		case out.State == "blocked":
			code = http.StatusConflict
		case out.State == "invalid":
			code = http.StatusUnprocessableEntity
		case out.Deliveries > 1:
			code = http.StatusOK
		}
		w.Header().Set("Location", path+"/"+url.PathEscape(out.Event))
		writeResponse(w, code, out)
		return nil
	})
	register("GET "+path+"/{event}", func(w http.ResponseWriter, r *http.Request, token string) error {
		out, err := backend.ConnectorEventByToken(r.Context(), token, r.PathValue("event"))
		if err == nil {
			writeResponse(w, http.StatusOK, out)
		}
		return err
	})
}
