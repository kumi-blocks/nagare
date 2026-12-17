package httpkit

import (
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"go.opentelemetry.io/otel/trace"
)

type Routes interface {
	Register(mux *http.ServeMux, authenticate func(http.Handler) http.Handler)
}

func NewRouter(logger *slog.Logger, authenticate func(http.Handler) http.Handler, routes ...Routes) http.Handler {
	mux := http.NewServeMux()
	for _, r := range routes {
		r.Register(mux, authenticate)
	}
	mux.HandleFunc("GET /nagare/v1/ping", func(w http.ResponseWriter, r *http.Request) {
		logger.InfoContext(r.Context(), "ping received")
		if err := WriteJSON(w, http.StatusOK, map[string]string{"status": "ok", "service": "platform-nagare"}); err != nil {
			logger.WarnContext(r.Context(), "write response failed", "error", err)
		}
	})
	notFound := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		WriteError(w, r, logger, errs.Newf(errs.NotFound, "route %s %s does not exist", r.Method, r.URL.Path))
	})
	mux.Handle("/nagare/v1/", authenticate(notFound))
	mux.Handle("/", notFound)
	return mux
}

func WriteError(w http.ResponseWriter, r *http.Request, logger *slog.Logger, err error) {
	traceID := ""
	if sc := trace.SpanContextFromContext(r.Context()); sc.HasTraceID() {
		traceID = sc.TraceID().String()
	}
	if werr := errs.WriteProblem(w, errs.ToProblem(err, r.URL.Path, traceID)); werr != nil {
		logger.WarnContext(r.Context(), "write problem response failed", "error", werr)
	}
}

func WriteJSON(w http.ResponseWriter, status int, body any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	return json.NewEncoder(w).Encode(body)
}
