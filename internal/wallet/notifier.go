package wallet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// enqueue writes a notification into the outbox, inside the payment's transaction.
func enqueue(ctx context.Context, tx pgx.Tx, walletID, transactionID int64, event string, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO notifications (transaction_id, wallet_id, event, payload) VALUES ($1, $2, $3, $4)`,
		transactionID, walletID, event, data)
	return err
}

// NotifierConfig are the worker's settings.
type NotifierConfig struct {
	URL          string        // where notifications are POSTed (the push-notification service)
	Timeout      time.Duration // how long one delivery attempt may take
	MaxAttempts  int           // after this many failures a notification is "dead"
	BaseDelay    time.Duration // wait before the first retry; doubles each time
	MaxDelay     time.Duration // the longest wait between retries
	BatchSize    int           // how many notifications to take at once
	PollInterval time.Duration // how often to look for work when there is none
}

// DefaultNotifierConfig: 5 s per attempt, 8 attempts, retries after about
// 1 s, 2 s, 4 s ... up to 5 minutes apart.
var DefaultNotifierConfig = NotifierConfig{
	Timeout:      5 * time.Second,
	MaxAttempts:  8,
	BaseDelay:    time.Second,
	MaxDelay:     5 * time.Minute,
	BatchSize:    10,
	PollInterval: time.Second,
}

// Notifier is the background worker that sends the outbox.
//
// Delivery is "at least once": if the worker crashes after the receiver got a
// notification but before it was marked sent, it is sent again later. Every
// notification carries its id (body and X-Notification-Id header) so the receiver
// can ignore one it has already seen.
type Notifier struct {
	pool   *pgxpool.Pool
	cfg    NotifierConfig
	client *http.Client
	log    *slog.Logger
	// lease: how long a claimed notification stays hidden from other workers.
	// Longer than one attempt can take, so a live worker never loses its claim;
	// if the worker dies, the notification becomes due again when it runs out.
	lease time.Duration
}

// NewNotifier checks the settings and builds the worker.
func NewNotifier(pool *pgxpool.Pool, cfg NotifierConfig, log *slog.Logger) (*Notifier, error) {
	u, err := url.Parse(cfg.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("notification URL must be an http(s) URL, got %q", cfg.URL)
	}
	if cfg.Timeout <= 0 || cfg.MaxAttempts < 1 || cfg.BaseDelay <= 0 || cfg.MaxDelay < cfg.BaseDelay ||
		cfg.BatchSize < 1 || cfg.PollInterval <= 0 {
		return nil, fmt.Errorf("notifier settings out of range: %+v", cfg)
	}
	return &Notifier{
		pool: pool,
		cfg:  cfg,
		log:  log,
		client: &http.Client{
			// Go's default client has NO timeout: one receiver that never answers
			// would freeze the worker forever.
			Timeout: cfg.Timeout,
			// Don't follow redirects: notifications go to the configured address only.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		lease: cfg.Timeout + 10*time.Second,
	}, nil
}

// Run sends notifications until ctx is cancelled. On cancel it stops taking new
// work but lets the deliveries already in progress finish.
func (n *Notifier) Run(ctx context.Context) {
	for ctx.Err() == nil {
		count, err := n.RunOnce(ctx)
		if err != nil && ctx.Err() == nil {
			n.log.Error("notifier: claiming work failed", "err", err)
		}
		if count == 0 || err != nil {
			select {
			case <-ctx.Done():
			case <-time.After(n.cfg.PollInterval):
			}
		}
	}
}

type outboxItem struct {
	ID            int64           `db:"id"`
	TransactionID int64           `db:"transaction_id"`
	WalletID      int64           `db:"wallet_id"`
	Event         string          `db:"event"`
	Payload       json.RawMessage `db:"payload"`
	Attempts      int             `db:"attempts"`
	CreatedAt     time.Time       `db:"created_at"`
}

// RunOnce claims the notifications that are due and delivers them, in parallel.
// It returns how many it tried.
func (n *Notifier) RunOnce(ctx context.Context) (int, error) {
	// One statement claims a batch: it counts the attempt and pushes
	// next_attempt_at forward by the lease, so other workers skip these rows.
	// SKIP LOCKED lets two workers claiming at the same moment take different
	// rows instead of queueing behind each other.
	rows, err := n.pool.Query(ctx, `
		UPDATE notifications
		SET attempts = attempts + 1,
		    next_attempt_at = now() + make_interval(secs => $2)
		WHERE id IN (
		    SELECT id FROM notifications
		    WHERE status = 'pending' AND next_attempt_at <= now()
		    ORDER BY next_attempt_at, id
		    LIMIT $1
		    FOR UPDATE SKIP LOCKED)
		RETURNING id, transaction_id, wallet_id, event, payload, attempts, created_at`,
		n.cfg.BatchSize, n.lease.Seconds())
	if err != nil {
		return 0, err
	}
	items, err := pgx.CollectRows(rows, pgx.RowToStructByName[outboxItem])
	if err != nil {
		return 0, err
	}
	var wg sync.WaitGroup
	for _, item := range items {
		wg.Go(func() { n.deliver(item) })
	}
	wg.Wait()
	return len(items), nil
}

// deliver makes one attempt and records the outcome. It deliberately doesn't use
// the Run context: a shutdown lets an attempt in progress finish (bounded by the
// client timeout) rather than cutting it off halfway.
func (n *Notifier) deliver(item outboxItem) {
	body, err := json.Marshal(map[string]any{
		"id":             item.ID,
		"event":          item.Event,
		"wallet_id":      item.WalletID,
		"transaction_id": item.TransactionID,
		"created_at":     item.CreatedAt,
		"data":           item.Payload,
	})
	if err != nil {
		n.record(item, err.Error(), true)
		return
	}
	req, err := http.NewRequest(http.MethodPost, n.cfg.URL, bytes.NewReader(body))
	if err != nil {
		n.record(item, err.Error(), true)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Notification-Id", fmt.Sprint(item.ID))

	resp, err := n.client.Do(req)
	if err != nil {
		n.record(item, err.Error(), false) // network error or timeout: try again later
		return
	}
	// Read a little of the body so the connection can be reused, then close it.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	resp.Body.Close()

	code := resp.StatusCode
	switch {
	case code >= 200 && code < 300:
		n.record(item, "", false)
	case code == http.StatusRequestTimeout || code == http.StatusTooManyRequests || code >= 500:
		// The receiver is busy or broken for now: retry later.
		n.record(item, fmt.Sprintf("receiver answered %d", code), false)
	default:
		// Other 4xx and 3xx won't fix themselves by retrying (bad request,
		// wrong address): stop now and let a person look at it.
		n.record(item, fmt.Sprintf("receiver answered %d; not retrying", code), true)
	}
}

// record saves the result of an attempt: sent, retry later (with backoff), or dead.
func (n *Notifier) record(item outboxItem, failure string, permanent bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if len(failure) > 500 {
		failure = failure[:500]
	}
	var err error
	switch {
	case failure == "":
		_, err = n.pool.Exec(ctx,
			`UPDATE notifications SET status = 'sent', sent_at = now(), last_error = NULL WHERE id = $1`, item.ID)
	case permanent || item.Attempts >= n.cfg.MaxAttempts:
		_, err = n.pool.Exec(ctx,
			`UPDATE notifications SET status = 'dead', last_error = $2 WHERE id = $1`, item.ID, failure)
		n.log.Warn("notification gave up", "id", item.ID, "attempts", item.Attempts, "err", failure)
	default:
		_, err = n.pool.Exec(ctx,
			`UPDATE notifications SET next_attempt_at = now() + make_interval(secs => $2), last_error = $3 WHERE id = $1`,
			item.ID, n.backoff(item.Attempts).Seconds(), failure)
	}
	if err != nil {
		// The notification keeps its lease and becomes due again when it expires.
		n.log.Error("notifier: saving a result failed", "id", item.ID, "err", err)
	}
}

// backoff is the wait before the next try: BaseDelay doubled for each failed
// attempt, capped at MaxDelay, with random "jitter" between half and all of it,
// so many failed notifications don't all retry at the same instant.
func (n *Notifier) backoff(attempts int) time.Duration {
	d := n.cfg.MaxDelay
	if shift := attempts - 1; shift < 30 {
		if v := n.cfg.BaseDelay << shift; v > 0 && v < d {
			d = v
		}
	}
	return d/2 + rand.N(d/2+1)
}

// Notification is one outbox row, for the admin endpoints.
type Notification struct {
	ID            int64      `json:"id"`
	TransactionID int64      `json:"transaction_id"`
	WalletID      int64      `json:"wallet_id"`
	Event         string     `json:"event"`
	Status        string     `json:"status"`
	Attempts      int        `json:"attempts"`
	LastError     *string    `json:"last_error"`
	NextAttemptAt time.Time  `json:"next_attempt_at"`
	CreatedAt     time.Time  `json:"created_at"`
	SentAt        *time.Time `json:"sent_at"`
}

const notificationColumns = `id, transaction_id, wallet_id, event, status, attempts, last_error, next_attempt_at, created_at, sent_at`

// Notifications lists the newest notifications with a status (dead, pending, sent).
func (s *Service) Notifications(ctx context.Context, status string, limit int) ([]Notification, error) {
	if status != "dead" && status != "pending" && status != "sent" {
		return nil, &InputError{"status must be dead, pending or sent"}
	}
	if limit < 1 || limit > 500 {
		return nil, &InputError{"limit must be between 1 and 500"}
	}
	rows, err := s.pool.Query(ctx,
		`SELECT `+notificationColumns+` FROM notifications WHERE status = $1 ORDER BY id DESC LIMIT $2`, status, limit)
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Notification])
	if out == nil && err == nil {
		out = []Notification{}
	}
	return out, err
}

// RetryNotification puts a dead notification back in the queue, with a fresh
// set of attempts, after a person has fixed whatever was wrong.
func (s *Service) RetryNotification(ctx context.Context, id int64) (Notification, error) {
	rows, err := s.pool.Query(ctx, `
		UPDATE notifications
		SET status = 'pending', attempts = 0, next_attempt_at = now(), last_error = NULL
		WHERE id = $1 AND status = 'dead'
		RETURNING `+notificationColumns, id)
	if err != nil {
		return Notification{}, err
	}
	n, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[Notification])
	if !errors.Is(err, pgx.ErrNoRows) {
		return n, err
	}
	var status string
	err = s.pool.QueryRow(ctx, `SELECT status FROM notifications WHERE id = $1`, id).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return Notification{}, fmt.Errorf("notification %d: %w", id, ErrNotFound)
	}
	if err != nil {
		return Notification{}, err
	}
	return Notification{}, &RuleError{fmt.Sprintf("only dead notifications can be retried; this one is %s", status)}
}
