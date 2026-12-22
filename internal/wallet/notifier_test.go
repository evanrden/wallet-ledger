package wallet

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// clearOutbox marks every pending notification from earlier tests as sent, so a
// test's worker only sees the notifications that test creates.
func clearOutbox(t *testing.T) {
	t.Helper()
	if _, err := testPool.Exec(context.Background(),
		`UPDATE notifications SET status = 'sent', sent_at = now() WHERE status = 'pending'`); err != nil {
		t.Fatal(err)
	}
}

var fastRetries = NotifierConfig{
	Timeout:      time.Second,
	MaxAttempts:  3,
	BaseDelay:    time.Millisecond,
	MaxDelay:     4 * time.Millisecond,
	BatchSize:    10,
	PollInterval: 5 * time.Millisecond,
}

func newNotifier(t *testing.T, url string, change func(*NotifierConfig)) *Notifier {
	t.Helper()
	cfg := fastRetries
	cfg.URL = url
	if change != nil {
		change(&cfg)
	}
	n, err := NewNotifier(testPool, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// receiver is a fake notification service that records what it gets.
type receiver struct {
	*httptest.Server
	mu   sync.Mutex
	got  []map[string]any
	hdrs []http.Header
	hits atomic.Int32
}

func newReceiver(t *testing.T, answer func(w http.ResponseWriter, r *http.Request)) *receiver {
	t.Helper()
	rc := &receiver{}
	rc.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rc.hits.Add(1)
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		rc.mu.Lock()
		rc.got = append(rc.got, body)
		rc.hdrs = append(rc.hdrs, r.Header.Clone())
		rc.mu.Unlock()
		answer(w, r)
	}))
	t.Cleanup(rc.Close)
	return rc
}

func answerWith(code int) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) }
}

type outboxRow struct {
	status, lastError string
	attempts          int
	nextAttempt       time.Time
}

func outboxState(t *testing.T, id int64) outboxRow {
	t.Helper()
	var r outboxRow
	if err := testPool.QueryRow(context.Background(),
		`SELECT status, coalesce(last_error, ''), attempts, next_attempt_at FROM notifications WHERE id = $1`, id).
		Scan(&r.status, &r.lastError, &r.attempts, &r.nextAttempt); err != nil {
		t.Fatal(err)
	}
	return r
}

// notificationFor returns the id of the newest notification of a wallet.
func notificationFor(t *testing.T, walletID int64) int64 {
	t.Helper()
	var id int64
	if err := testPool.QueryRow(context.Background(),
		`SELECT id FROM notifications WHERE wallet_id = $1 ORDER BY id DESC LIMIT 1`, walletID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestPaymentsWriteTheirNotificationsInTheSameTransaction(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	ani := api.createWallet("Ani")
	topUp := api.topUp(ani, 100_000)
	budi := api.createWallet("Budi")
	key := newKey()
	body := map[string]any{"from_wallet_id": ani, "to_wallet_id": budi, "amount": 30_000, "note": "pulsa"}
	sent := api.send(key, body)

	type row struct {
		Wallet  int64
		Event   string
		Payload map[string]any
	}
	rowsFor := func(txID any) []row {
		rows, err := testPool.Query(context.Background(),
			`SELECT wallet_id, event, payload FROM notifications WHERE transaction_id = $1 ORDER BY id`, int64(txID.(float64)))
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var out []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.Wallet, &r.Event, &r.Payload); err != nil {
				t.Fatal(err)
			}
			out = append(out, r)
		}
		return out
	}

	got := rowsFor(topUp.body["transaction_id"])
	if len(got) != 1 || got[0].Event != "topup.received" || got[0].Wallet != ani || got[0].Payload["balance"].(float64) != 100_000 {
		t.Errorf("top-up notification: %+v", got)
	}
	got = rowsFor(sent.body["transaction_id"])
	if len(got) != 2 {
		t.Fatalf("a transfer should notify both sides, got %+v", got)
	}
	if got[0].Event != "transfer.sent" || got[0].Wallet != ani || got[0].Payload["balance"].(float64) != 70_000 ||
		int64(got[0].Payload["to_wallet_id"].(float64)) != budi || got[0].Payload["note"] != "pulsa" {
		t.Errorf("sender's notification: %+v", got[0])
	}
	if got[1].Event != "transfer.received" || got[1].Wallet != budi || got[1].Payload["balance"].(float64) != 30_000 ||
		int64(got[1].Payload["from_wallet_id"].(float64)) != ani {
		t.Errorf("receiver's notification: %+v", got[1])
	}

	// A refused payment and a replayed one write nothing.
	count := func() (n int) {
		_ = testPool.QueryRow(context.Background(), `SELECT count(*) FROM notifications WHERE wallet_id IN ($1, $2)`, ani, budi).Scan(&n)
		return n
	}
	before := count()
	api.send(newKey(), map[string]any{"from_wallet_id": ani, "to_wallet_id": budi, "amount": 999_999})
	api.send(key, body)
	if after := count(); after != before {
		t.Errorf("notifications went from %d to %d", before, after)
	}
}

func TestNotifierDeliversWithAnIdForDeduplication(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	clearOutbox(t)
	id := api.createWallet("Citra")
	api.topUp(id, 12_345)
	nid := notificationFor(t, id)

	rc := newReceiver(t, answerWith(http.StatusNoContent))
	n := newNotifier(t, rc.URL, nil)
	if count, err := n.RunOnce(context.Background()); err != nil || count != 1 {
		t.Fatalf("RunOnce: %d, %v", count, err)
	}
	if st := outboxState(t, nid); st.status != "sent" || st.attempts != 1 {
		t.Errorf("state after delivery: %+v", st)
	}
	got := rc.got[0]
	if int64(got["id"].(float64)) != nid || rc.hdrs[0].Get("X-Notification-Id") != fmt.Sprint(nid) {
		t.Errorf("the id must be in the body and the header: %v %v", got, rc.hdrs[0])
	}
	data := got["data"].(map[string]any)
	if got["event"] != "topup.received" || data["amount"].(float64) != 12_345 || int64(got["wallet_id"].(float64)) != id {
		t.Errorf("body: %v", got)
	}
	// Nothing left to do.
	if count, _ := n.RunOnce(context.Background()); count != 0 {
		t.Errorf("sent again: %d", count)
	}
}

func TestNotifierRetriesThenGivesUpAndCanBeRetriedByHand(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	clearOutbox(t)
	id := api.createWallet("Dodi")
	api.topUp(id, 5_000)
	nid := notificationFor(t, id)

	var broken atomic.Bool
	broken.Store(true)
	rc := newReceiver(t, func(w http.ResponseWriter, _ *http.Request) {
		if broken.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	n := newNotifier(t, rc.URL, nil) // 3 attempts, ms-long waits

	deadline := time.Now().Add(5 * time.Second)
	for outboxState(t, nid).status != "dead" && time.Now().Before(deadline) {
		if _, err := n.RunOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	st := outboxState(t, nid)
	if st.status != "dead" || st.attempts != 3 || rc.hits.Load() != 3 || !strings.Contains(st.lastError, "503") {
		t.Fatalf("want dead after exactly 3 attempts: %+v, receiver hit %d times", st, rc.hits.Load())
	}

	// It shows up in the dead list...
	res := api.do("GET", "/notifications?status=dead&limit=500", nil)
	if !strings.Contains(res.raw, fmt.Sprintf(`"id":%d,`, nid)) {
		t.Errorf("dead list doesn't include %d: %s", nid, res.raw)
	}
	// ...a person fixes the receiver and retries it.
	broken.Store(false)
	res = api.do("POST", fmt.Sprintf("/notifications/%d/retry", nid), nil)
	if res.status != 200 || res.body["status"] != "pending" || res.body["attempts"].(float64) != 0 {
		t.Fatalf("retry: %d %s", res.status, res.raw)
	}
	if _, err := n.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st := outboxState(t, nid); st.status != "sent" {
		t.Errorf("after the manual retry: %+v", st)
	}
	expectProblem(t, api.do("POST", fmt.Sprintf("/notifications/%d/retry", nid), nil), 422, "this one is sent")
	expectProblem(t, api.do("POST", "/notifications/999999999999/retry", nil), 404, "")
	expectProblem(t, api.do("GET", "/notifications?status=lost", nil), 400, "dead, pending or sent")
}

func TestAFailedAttemptWaitsBeforeTheNextOne(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	clearOutbox(t)
	id := api.createWallet("Eka")
	api.topUp(id, 1_000)
	nid := notificationFor(t, id)

	rc := newReceiver(t, answerWith(http.StatusInternalServerError))
	n := newNotifier(t, rc.URL, func(c *NotifierConfig) { c.BaseDelay = time.Hour; c.MaxDelay = 2 * time.Hour })
	before := time.Now()
	if count, _ := n.RunOnce(context.Background()); count != 1 {
		t.Fatalf("first attempt: %d", count)
	}
	if count, _ := n.RunOnce(context.Background()); count != 0 {
		t.Errorf("retried at once instead of waiting")
	}
	// First retry: between half and all of BaseDelay (1 hour) from now.
	wait := outboxState(t, nid).nextAttempt.Sub(before)
	if wait < 29*time.Minute || wait > 61*time.Minute {
		t.Errorf("next attempt in %v; want 30 to 60 minutes", wait)
	}
}

func TestBackoffDoublesWithJitterAndACap(t *testing.T) {
	n := &Notifier{cfg: NotifierConfig{BaseDelay: time.Second, MaxDelay: time.Minute}}
	for attempts := 1; attempts <= 12; attempts++ {
		full := min(time.Second<<(attempts-1), time.Minute)
		seen := map[time.Duration]bool{}
		for range 500 {
			d := n.backoff(attempts)
			if d < full/2 || d > full {
				t.Fatalf("attempt %d: %v outside [%v, %v]", attempts, d, full/2, full)
			}
			seen[d] = true
		}
		if len(seen) < 10 {
			t.Errorf("attempt %d: jitter gave only %d different waits", attempts, len(seen))
		}
	}
	if d := n.backoff(500); d > time.Minute { // a huge attempt count must not overflow
		t.Errorf("attempt 500: %v", d)
	}
}

func TestASlowReceiverTimesOut(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	clearOutbox(t)
	id := api.createWallet("Fajar")
	api.topUp(id, 1_000)
	nid := notificationFor(t, id)

	rc := newReceiver(t, func(w http.ResponseWriter, r *http.Request) {
		select { // hangs for 5 s unless the worker gives up first
		case <-time.After(5 * time.Second):
		case <-r.Context().Done():
		}
	})
	n := newNotifier(t, rc.URL, func(c *NotifierConfig) { c.Timeout = 300 * time.Millisecond })
	start := time.Now()
	if _, err := n.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("the worker waited %v for a slow receiver", took)
	}
	if st := outboxState(t, nid); st.status != "pending" || !strings.Contains(st.lastError, "Timeout") {
		t.Errorf("should be waiting for a retry after a timeout: %+v", st)
	}
}

func TestClientErrorsAndRedirectsAreNotRetried(t *testing.T) {
	cases := []struct {
		code       int
		wantStatus string
	}{
		{http.StatusBadRequest, "dead"},
		{http.StatusNotFound, "dead"},
		{http.StatusFound, "dead"},              // a redirect: never followed
		{http.StatusTooManyRequests, "pending"}, // "slow down": try again later
		{http.StatusRequestTimeout, "pending"},
	}
	api := newAPI(t, DefaultLimits)
	for _, c := range cases {
		t.Run(fmt.Sprint(c.code), func(t *testing.T) {
			clearOutbox(t)
			id := api.createWallet("Gita")
			api.topUp(id, 1_000)
			nid := notificationFor(t, id)

			var followed atomic.Bool
			elsewhere := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed.Store(true) }))
			defer elsewhere.Close()
			rc := newReceiver(t, func(w http.ResponseWriter, r *http.Request) {
				if c.code == http.StatusFound {
					http.Redirect(w, r, elsewhere.URL, http.StatusFound)
					return
				}
				w.WriteHeader(c.code)
			})
			if _, err := newNotifier(t, rc.URL, nil).RunOnce(context.Background()); err != nil {
				t.Fatal(err)
			}
			st := outboxState(t, nid)
			if st.status != c.wantStatus || st.attempts != 1 {
				t.Errorf("after %d: %+v, want %s", c.code, st, c.wantStatus)
			}
			if followed.Load() {
				t.Error("the redirect was followed")
			}
		})
	}
}

func TestTwoWorkersSendEachNotificationOnce(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	clearOutbox(t)
	id := api.createWallet("Hadi")
	for range 20 {
		api.topUp(id, 1_000)
	}
	var mu sync.Mutex
	perID := map[string]int{}
	rc := newReceiver(t, func(_ http.ResponseWriter, r *http.Request) {
		time.Sleep(30 * time.Millisecond) // slow enough for the two workers to overlap
		mu.Lock()
		perID[r.Header.Get("X-Notification-Id")]++
		mu.Unlock()
	})

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for range 2 {
		n := newNotifier(t, rc.URL, func(c *NotifierConfig) { c.BatchSize = 3 })
		wg.Go(func() { n.Run(ctx) })
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var pending int
		_ = testPool.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE status = 'pending'`).Scan(&pending)
		if pending == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	wg.Wait()

	if len(perID) != 20 {
		t.Errorf("%d different notifications delivered, want 20", len(perID))
	}
	for nid, times := range perID {
		if times != 1 {
			t.Errorf("notification %s delivered %d times", nid, times)
		}
	}
}

func TestShutdownLetsTheDeliveryInProgressFinish(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	clearOutbox(t)
	id := api.createWallet("Indah")
	api.topUp(id, 1_000)
	nid := notificationFor(t, id)

	started := make(chan struct{}, 1)
	rc := newReceiver(t, func(http.ResponseWriter, *http.Request) {
		started <- struct{}{}
		time.Sleep(300 * time.Millisecond)
	})
	n := newNotifier(t, rc.URL, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { n.Run(ctx); close(done) }()

	<-started
	cancel() // Ctrl+C while the receiver is still working on it
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker didn't stop")
	}
	if st := outboxState(t, nid); st.status != "sent" {
		t.Errorf("the delivery in progress was cut off: %+v", st)
	}
}

func TestAWorkerThatDiedMidSendIsCoveredByTheLease(t *testing.T) {
	// A worker claimed a notification and then crashed: the claim (lease) makes
	// it invisible for a while, then it's due again and another worker sends it.
	// The receiver may now get it twice, which is why it carries an id.
	api := newAPI(t, DefaultLimits)
	clearOutbox(t)
	id := api.createWallet("Joko")
	api.topUp(id, 1_000)
	nid := notificationFor(t, id)
	if _, err := testPool.Exec(context.Background(), `UPDATE notifications
		SET attempts = attempts + 1, next_attempt_at = now() + interval '300 milliseconds' WHERE id = $1`, nid); err != nil {
		t.Fatal(err)
	}

	rc := newReceiver(t, answerWith(http.StatusOK))
	n := newNotifier(t, rc.URL, nil)
	if count, _ := n.RunOnce(context.Background()); count != 0 {
		t.Fatal("took a notification another worker still holds")
	}
	time.Sleep(400 * time.Millisecond)
	if count, _ := n.RunOnce(context.Background()); count != 1 {
		t.Fatal("didn't pick it up after the lease ran out")
	}
	if st := outboxState(t, nid); st.status != "sent" || st.attempts != 2 {
		t.Errorf("%+v", st)
	}
}

func TestNotifierSettingsAreChecked(t *testing.T) {
	for _, url := range []string{"", "not a url", "ftp://example.com/hook", "http://"} {
		cfg := fastRetries
		cfg.URL = url
		if _, err := NewNotifier(testPool, cfg, nil); err == nil {
			t.Errorf("URL %q should be refused", url)
		}
	}
	for i, change := range []func(*NotifierConfig){
		func(c *NotifierConfig) { c.Timeout = 0 },
		func(c *NotifierConfig) { c.MaxAttempts = 0 },
		func(c *NotifierConfig) { c.BaseDelay = 0 },
		func(c *NotifierConfig) { c.MaxDelay = c.BaseDelay - 1 },
		func(c *NotifierConfig) { c.BatchSize = 0 },
		func(c *NotifierConfig) { c.PollInterval = 0 },
	} {
		cfg := fastRetries
		cfg.URL = "http://example.com/hook"
		change(&cfg)
		if _, err := NewNotifier(testPool, cfg, nil); err == nil {
			t.Errorf("setting change %d should be refused", i)
		}
	}
}
