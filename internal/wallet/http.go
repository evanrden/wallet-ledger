package wallet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Routes returns the HTTP API.
func (s *Service) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /wallets", s.handleCreateWallet)
	mux.HandleFunc("GET /wallets/{id}", s.handleGetWallet)
	mux.HandleFunc("POST /wallets/{id}/topups", s.handleTopUp)
	mux.HandleFunc("GET /wallets/{id}/entries", s.handleEntries)
	mux.HandleFunc("POST /transfers", s.handleTransfer)
	mux.HandleFunc("GET /notifications", s.handleNotifications)
	mux.HandleFunc("POST /notifications/{id}/retry", s.handleRetryNotification)
	mux.HandleFunc("GET /audit", s.handleAudit)
	mux.HandleFunc("GET /health", s.handleHealth)
	return withTimeout(problemsForUnmatched(mux), 10*time.Second)
}

// withTimeout gives every request a deadline, so a request stuck waiting for a
// database connection gives up (503) instead of hanging.
func withTimeout(next http.Handler, d time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), d)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// problemsForUnmatched turns Go's plain-text 404 and 405 answers for unknown
// URLs into the same JSON error format as every other error.
func problemsForUnmatched(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, pattern := mux.Handler(r); pattern != "" {
			mux.ServeHTTP(w, r)
			return
		}
		// Let the mux decide between 404 and 405 (and the Allow header) on a
		// throwaway writer, then answer in our own format.
		rec := &statusRecorder{header: http.Header{}}
		mux.ServeHTTP(rec, r)
		if allow := rec.header.Get("Allow"); allow != "" {
			w.Header().Set("Allow", allow)
		}
		detail := "no such endpoint"
		if rec.status == http.StatusMethodNotAllowed {
			detail = fmt.Sprintf("%s is not allowed here", r.Method)
		}
		writeProblem(w, rec.status, detail)
	})
}

// statusRecorder keeps only the status and headers a handler writes.
type statusRecorder struct {
	header http.Header
	status int
}

func (s *statusRecorder) Header() http.Header         { return s.header }
func (s *statusRecorder) Write(b []byte) (int, error) { return len(b), nil }
func (s *statusRecorder) WriteHeader(code int)        { s.status = code }

func (s *Service) handleCreateWallet(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name *string `json:"name"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		s.writeError(w, r, err)
		return
	}
	if body.Name == nil {
		s.writeError(w, r, &InputError{"name is required"})
		return
	}
	wallet, err := s.CreateWallet(r.Context(), *body.Name)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	w.Header().Set("Location", fmt.Sprintf("/wallets/%d", wallet.ID))
	writeJSON(w, http.StatusCreated, wallet)
}

func (s *Service) handleGetWallet(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	wallet, err := s.GetWallet(r.Context(), id)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, wallet)
}

func (s *Service) handleTopUp(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	var body struct {
		Amount *int64 `json:"amount"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		s.writeError(w, r, err)
		return
	}
	if body.Amount == nil {
		s.writeError(w, r, &InputError{"amount is required"})
		return
	}
	res, replayed, err := s.TopUp(r.Context(), id, *body.Amount, r.Header.Get("Idempotency-Key"))
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	writeCreated(w, res, replayed)
}

func (s *Service) handleTransfer(w http.ResponseWriter, r *http.Request) {
	var body struct {
		FromWalletID *int64  `json:"from_wallet_id"`
		ToWalletID   *int64  `json:"to_wallet_id"`
		Amount       *int64  `json:"amount"`
		Note         *string `json:"note"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		s.writeError(w, r, err)
		return
	}
	for field, v := range map[string]*int64{"from_wallet_id": body.FromWalletID, "to_wallet_id": body.ToWalletID, "amount": body.Amount} {
		if v == nil {
			s.writeError(w, r, &InputError{field + " is required"})
			return
		}
	}
	req := TransferRequest{From: *body.FromWalletID, To: *body.ToWalletID, Amount: *body.Amount}
	if body.Note != nil {
		req.Note = *body.Note
	}
	res, replayed, err := s.Transfer(r.Context(), req, r.Header.Get("Idempotency-Key"))
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	writeCreated(w, res, replayed)
}

// writeCreated answers 201. A replayed answer is marked so the app can tell
// "this is the earlier payment" from "a new payment was made".
func writeCreated(w http.ResponseWriter, v any, replayed bool) {
	if replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	writeJSON(w, http.StatusCreated, v)
}

func (s *Service) handleEntries(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			s.writeError(w, r, &InputError{"limit must be a whole number"})
			return
		}
		limit = n
	}
	entries, err := s.Entries(r.Context(), id, limit)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"wallet_id": id, "entries": entries})
}

func (s *Service) handleNotifications(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	if status == "" {
		status = "dead"
	}
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			s.writeError(w, r, &InputError{"limit must be a whole number"})
			return
		}
		limit = n
	}
	list, err := s.Notifications(r.Context(), status, limit)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": status, "notifications": list})
}

func (s *Service) handleRetryNotification(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	n, err := s.RetryNotification(r.Context(), id)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, n)
}

func (s *Service) handleAudit(w http.ResponseWriter, r *http.Request) {
	report, err := s.Audit(r.Context())
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Service) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.pool.Ping(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "database unreachable"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// Ids in URLs are positive whole numbers that fit in a bigint. Anything else
// ("abc", "0", "-1", 30 digits) can't exist, so it's a 404.
var idPattern = regexp.MustCompile(`^[1-9][0-9]{0,17}$`)

func pathID(r *http.Request) (int64, error) {
	raw := r.PathValue("id")
	if !idPattern.MatchString(raw) {
		return 0, fmt.Errorf("id %q: %w", raw, ErrNotFound)
	}
	return strconv.ParseInt(raw, 10, 64)
}

// httpError is an error that already knows its HTTP status (bad JSON, too big, ...).
type httpError struct {
	status int
	msg    string
}

func (e *httpError) Error() string { return e.msg }

const maxBodyBytes = 64 << 10 // 64 KB is plenty for these requests

// decodeJSON reads exactly one JSON object into dst. Unknown fields, wrong types
// ("100" or 1.5 for a whole-number amount) and trailing data are refused rather
// than guessed at.
func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	if ct, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || ct != "application/json" {
		return &httpError{http.StatusUnsupportedMediaType, "send the body as JSON with Content-Type: application/json"}
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		var tooBig *http.MaxBytesError
		var typeErr *json.UnmarshalTypeError
		switch {
		case errors.As(err, &tooBig):
			return &httpError{http.StatusRequestEntityTooLarge, fmt.Sprintf("the body can be at most %d bytes", maxBodyBytes)}
		case errors.As(err, &typeErr):
			return &InputError{fmt.Sprintf("%s has the wrong type: expected %s", typeErr.Field, describeType(typeErr))}
		case errors.Is(err, io.EOF):
			return &InputError{"the body is empty"}
		default:
			return &InputError{"the body is not valid JSON: " + err.Error()}
		}
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return &InputError{"the body must be a single JSON object"}
	}
	return nil
}

func describeType(e *json.UnmarshalTypeError) string {
	switch e.Type.String() {
	case "int64":
		return "a whole number"
	case "string":
		return "a string"
	default:
		return e.Type.String()
	}
}

// writeError picks the status for an error. Anything unexpected is logged and
// answered with a plain 500, without internal details.
func (s *Service) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var input *InputError
	var rule *RuleError
	var he *httpError
	switch {
	case errors.Is(err, ErrNotFound):
		writeProblem(w, http.StatusNotFound, err.Error())
	case errors.As(err, &input):
		writeProblem(w, http.StatusBadRequest, input.Msg)
	case errors.As(err, &rule):
		writeProblem(w, http.StatusUnprocessableEntity, rule.Msg)
	case errors.As(err, &he):
		writeProblem(w, he.status, he.msg)
	case isRetryable(err):
		w.Header().Set("Retry-After", "1")
		writeProblem(w, http.StatusServiceUnavailable, "the database is busy right now; please try again")
	default:
		s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		writeProblem(w, http.StatusInternalServerError, "something went wrong on our side")
	}
}

// isRetryable: errors that mean "busy, try again", not "your request is wrong".
func isRetryable(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "55P03", // lock_not_available: waited over lock_timeout for a row
			"40P01", // deadlock_detected
			"40001", // serialization_failure
			"57014": // query_canceled (statement timeout)
			return true
		}
	}
	var connErr *pgconn.ConnectError
	return errors.As(err, &connErr)
}

type problem struct {
	Status int    `json:"status"`
	Title  string `json:"title"`
	Detail string `json:"detail"`
}

func writeProblem(w http.ResponseWriter, status int, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(problem{Status: status, Title: http.StatusText(status), Detail: detail})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
