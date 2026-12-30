// Package api serves the HTTP API.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"jobrunner/internal/job"
	"jobrunner/internal/store"
)

const (
	maxBody      = 1 << 20
	followPoll   = 250 * time.Millisecond
	logBatch     = 64
	defaultLimit = 50
	maxLimit     = 500
)

type Server struct {
	st       *store.Store
	log      *slog.Logger
	requests *prometheus.HistogramVec
}

func New(st *store.Store, log *slog.Logger, reg prometheus.Registerer) *Server {
	s := &Server{st: st, log: log, requests: prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "jobrunner_http_request_seconds", Help: "API request time by route and status.",
		Buckets: prometheus.ExponentialBuckets(0.001, 3, 10),
	}, []string{"route", "status"})}
	reg.MustRegister(s.requests, &queueCollector{st: st, log: log})
	return s
}

type handler func(w http.ResponseWriter, r *http.Request, u store.User) error

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok\n") })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := s.st.Ping(ctx); err != nil {
			http.Error(w, "database unreachable", http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, "ok\n")
	})
	for route, h := range map[string]handler{
		"POST /v1/jobs":             s.submit,
		"GET /v1/jobs":              s.list,
		"GET /v1/jobs/{id}":         s.get,
		"POST /v1/jobs/{id}/cancel": s.cancel,
		"GET /v1/jobs/{id}/logs":    s.logs,
		"GET /v1/workers":           adminOnly(s.workers),
		"POST /v1/users":            adminOnly(s.createUser),
	} {
		mux.Handle(route, s.wrap(route, h))
	}
	return mux
}

// apiError is an error whose text is safe to show to the caller.
type apiError struct {
	status int
	msg    string
}

func (e apiError) Error() string { return e.msg }

func badRequest(format string, args ...any) error {
	return apiError{http.StatusBadRequest, fmt.Sprintf(format, args...)}
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// wrap adds authentication, error replies and metrics to a handler.
func (s *Server) wrap(route string, h handler) http.Handler {
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		w := &statusWriter{ResponseWriter: rw}
		began := time.Now()
		defer func() {
			if !strings.HasSuffix(route, "/logs") { // a followed log lasts as long as its job
				s.requests.WithLabelValues(route, strconv.Itoa(w.status)).Observe(time.Since(began).Seconds())
			}
		}()
		err := s.authenticated(w, r, h)
		if err == nil || r.Context().Err() != nil {
			return
		}
		if w.status != 0 {
			// Too late for an error reply. Break the connection, so the client
			// can tell a cut-off response from a complete one.
			s.log.Error("response failed midway", "route", route, "error", err)
			panic(http.ErrAbortHandler)
		}
		var ae apiError
		switch {
		case errors.As(err, &ae):
		case errors.Is(err, store.ErrNotFound):
			ae = apiError{http.StatusNotFound, "not found"}
		case errors.Is(err, store.ErrFinished), errors.Is(err, store.ErrKeyReused), errors.Is(err, store.ErrNameTaken):
			ae = apiError{http.StatusConflict, err.Error()}
		default:
			s.log.Error("request failed", "route", route, "error", err)
			ae = apiError{http.StatusInternalServerError, "internal error"}
		}
		if ae.status == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", "Bearer")
		}
		writeJSON(w, ae.status, map[string]string{"error": ae.msg})
	})
}

func (s *Server) authenticated(w http.ResponseWriter, r *http.Request, h handler) error {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || token == "" {
		return apiError{http.StatusUnauthorized, "missing bearer token"}
	}
	u, err := s.st.UserByToken(r.Context(), token)
	if errors.Is(err, store.ErrNotFound) {
		return apiError{http.StatusUnauthorized, "invalid token"}
	}
	if err != nil {
		return err
	}
	return h(w, r, u)
}

func adminOnly(h handler) handler {
	return func(w http.ResponseWriter, r *http.Request, u store.User) error {
		if !u.Admin {
			return apiError{http.StatusForbidden, "admins only"}
		}
		return h(w, r, u)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	return json.NewEncoder(w).Encode(v)
}

func readJSON(w http.ResponseWriter, r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields() // a misspelled field should fail, not be ignored
	if err := dec.Decode(v); err != nil {
		return badRequest("invalid request body: %v", err)
	}
	if dec.More() {
		return badRequest("invalid request body: more than one JSON value")
	}
	return nil
}

func jobID(r *http.Request) (int64, error) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		return 0, badRequest("job id must be a positive number")
	}
	return id, nil
}

// intParam reads an optional whole number from the query string.
func intParam(r *http.Request, name string, def, lo, hi int64) (int64, error) {
	raw := r.URL.Query().Get(name)
	if raw == "" {
		return def, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < lo || v > hi {
		return 0, badRequest("%s must be a number from %d to %d", name, lo, hi)
	}
	return v, nil
}

func (s *Server) submit(w http.ResponseWriter, r *http.Request, u store.User) error {
	var spec job.Spec
	if err := readJSON(w, r, &spec); err != nil {
		return err
	}
	if err := spec.Normalize(); err != nil {
		return badRequest("%v", err)
	}
	key := r.Header.Get("Idempotency-Key")
	if len(key) > 200 {
		return badRequest("Idempotency-Key is longer than 200 bytes")
	}
	id, created, err := s.st.Submit(r.Context(), u.ID, spec, key)
	if err != nil {
		return err
	}
	j, err := s.st.Get(r.Context(), u, id)
	if err != nil {
		return err
	}
	status := http.StatusCreated
	if !created {
		status = http.StatusOK
	}
	w.Header().Set("Location", fmt.Sprintf("/v1/jobs/%d", id))
	return writeJSON(w, status, j)
}

func (s *Server) list(w http.ResponseWriter, r *http.Request, u store.User) error {
	q := r.URL.Query()
	f := store.ListFilter{State: job.State(q.Get("state")), AllUsers: q.Get("all") == "true"}
	if f.State != "" && !f.State.Valid() {
		return badRequest("unknown state %q", f.State)
	}
	if f.AllUsers && !u.Admin {
		return apiError{http.StatusForbidden, "only admins can list everyone's jobs"}
	}
	limit, err := intParam(r, "limit", defaultLimit, 1, maxLimit)
	if err != nil {
		return err
	}
	f.Limit = int(limit)
	if f.Before, err = intParam(r, "before", 0, 1, math.MaxInt64); err != nil {
		return err
	}
	jobs, err := s.st.List(r.Context(), u, f)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
}

func (s *Server) get(w http.ResponseWriter, r *http.Request, u store.User) error {
	id, err := jobID(r)
	if err != nil {
		return err
	}
	j, err := s.st.Get(r.Context(), u, id)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, j)
}

func (s *Server) cancel(w http.ResponseWriter, r *http.Request, u store.User) error {
	id, err := jobID(r)
	if err != nil {
		return err
	}
	state, err := s.st.Cancel(r.Context(), u, id)
	if err != nil {
		return err
	}
	status := http.StatusOK
	if state == job.Running {
		status = http.StatusAccepted // the worker stops it on its next heartbeat
	}
	return writeJSON(w, status, map[string]any{"id": id, "state": state})
}

// logs sends a job's output as raw bytes. By default that is the latest attempt;
// ?attempt=N picks one. With ?follow=true it keeps streaming, through retries
// unless an attempt was picked, until the job is finished.
func (s *Server) logs(w http.ResponseWriter, r *http.Request, u store.User) error {
	id, err := jobID(r)
	if err != nil {
		return err
	}
	ctx := r.Context()
	state, current, err := s.st.Status(ctx, u, id)
	if err != nil {
		return err
	}
	picked, err := intParam(r, "attempt", 0, 1, math.MaxInt32)
	if err != nil {
		return err
	}
	if int(picked) > current {
		return apiError{http.StatusNotFound, fmt.Sprintf("job %d has no attempt %d yet", id, picked)}
	}
	follow := r.URL.Query().Get("follow") == "true"
	attempt, last := current, current
	if picked > 0 {
		attempt, last = int(picked), int(picked)
	} else if follow {
		last = math.MaxInt32
	}
	seq := -1

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	out := http.NewResponseController(w)
	for {
		// The state is read before the output: workers save all output before
		// the result, so if the job was done by now, this read gets everything.
		done := state.Terminal() || current > last
		for {
			chunks, err := s.st.ReadLog(ctx, id, attempt, seq, last, logBatch)
			if err != nil {
				return err
			}
			for _, c := range chunks {
				if c.Attempt != attempt && attempt > 0 {
					fmt.Fprintf(w, "[jobrunner: attempt %d]\n", c.Attempt)
				}
				attempt, seq = c.Attempt, c.Seq
				if _, err := w.Write(c.Data); err != nil {
					return err
				}
			}
			if len(chunks) < logBatch {
				break
			}
		}
		if done || !follow {
			return nil
		}
		if err := out.Flush(); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(followPoll):
		}
		if state, current, err = s.st.Status(ctx, u, id); err != nil {
			return err
		}
	}
}

func (s *Server) workers(w http.ResponseWriter, r *http.Request, _ store.User) error {
	list, err := s.st.Workers(r.Context())
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"workers": list})
}

var userNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

func (s *Server) createUser(w http.ResponseWriter, r *http.Request, _ store.User) error {
	u := store.User{Weight: 1}
	if err := readJSON(w, r, &u); err != nil {
		return err
	}
	if !userNameRE.MatchString(u.Name) {
		return badRequest("name must be 1-63 characters: lowercase letters, digits, dot, dash or underscore")
	}
	if u.Weight < 1 || u.Weight > 1000 {
		return badRequest("weight must be from 1 to 1000")
	}
	token := store.NewToken()
	if err := s.st.CreateUser(r.Context(), u, token); err != nil {
		return err
	}
	return writeJSON(w, http.StatusCreated, map[string]any{
		"name": u.Name, "weight": u.Weight, "admin": u.Admin, "token": token})
}
