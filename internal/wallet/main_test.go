package wallet

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/evanrden/wallet-ledger/internal/db"
)

// The tests run against a real PostgreSQL 18 that embedded-postgres downloads and
// starts in a temp folder on a free port, so nothing needs installing and it
// never clashes with a PostgreSQL already on port 5432.

var (
	testPool *pgxpool.Pool
	testURL  string
)

func TestMain(m *testing.M) { os.Exit(runTests(m)) }

func runTests(m *testing.M) int {
	dir, err := os.MkdirTemp("", "wallet-ledger-pg-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer os.RemoveAll(dir)

	port, err := freePort()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	var pgLog bytes.Buffer
	pg := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().
		Version(embeddedpostgres.V18).
		Port(uint32(port)).
		Database("wallet").
		Encoding("UTF8").
		Locale("C").
		RuntimePath(filepath.Join(dir, "runtime")).
		DataPath(filepath.Join(dir, "data")).
		BinariesPath(filepath.Join(dir, "bin")).
		StartTimeout(90 * time.Second).
		Logger(&pgLog))
	if err := pg.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "starting postgres:", err, pgLog.String())
		return 1
	}
	defer func() {
		if err := pg.Stop(); err != nil {
			fmt.Fprintln(os.Stderr, "stopping postgres:", err)
		}
	}()

	testURL = fmt.Sprintf("postgres://postgres:postgres@localhost:%d/wallet?sslmode=disable&pool_max_conns=20", port)
	ctx := context.Background()
	testPool, err = db.Open(ctx, testURL)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer testPool.Close()
	if err := db.CheckUTF8(ctx, testPool); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if _, err := db.Migrate(ctx, testPool); err != nil {
		fmt.Fprintln(os.Stderr, "migrating:", err)
		return 1
	}
	return m.Run()
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

// testAPI is the app plus helpers, like Laravel's $this->postJson().
type testAPI struct {
	t       *testing.T
	svc     *Service
	handler http.Handler
	logs    *syncBuffer
}

func newAPI(t *testing.T, limits Limits) *testAPI {
	t.Helper()
	logs := &syncBuffer{}
	svc, err := New(context.Background(), testPool, limits,
		slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	if err != nil {
		t.Fatal(err)
	}
	api := &testAPI{t: t, svc: svc, handler: svc.Routes(), logs: logs}
	// Every test ends with the ledger adding up and nothing unexpected logged.
	t.Cleanup(func() {
		report, err := svc.Audit(context.Background())
		if err != nil {
			t.Errorf("audit failed: %v", err)
		} else if !report.OK {
			t.Errorf("ledger doesn't add up after the test: %v", report.Problems)
		}
		if out := logs.String(); out != "" {
			t.Errorf("unexpected warnings or errors logged:\n%s", out)
		}
	})
	return api
}

type response struct {
	status int
	header http.Header
	body   map[string]any
	raw    string
}

// do sends a request. A string body is sent as-is; anything else as JSON.
func (a *testAPI) do(method, path string, body any) response {
	a.t.Helper()
	return a.request(method, path, body, nil)
}

// request is do() with extra headers. It only reads shared state, so tests can
// call it from many goroutines at once.
func (a *testAPI) request(method, path string, body any, headers map[string]string) response {
	a.t.Helper()
	var reader io.Reader
	switch b := body.(type) {
	case nil:
	case string:
		reader = strings.NewReader(b)
	default:
		data, err := json.Marshal(b)
		if err != nil {
			a.t.Fatal(err)
		}
		reader = bytes.NewReader(data)
	}
	req := httptest.NewRequest(method, path, reader)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	a.handler.ServeHTTP(rec, req)
	res := response{status: rec.Code, header: rec.Header(), raw: rec.Body.String()}
	_ = json.Unmarshal(rec.Body.Bytes(), &res.body)
	return res
}

func (a *testAPI) createWallet(name string) int64 {
	a.t.Helper()
	res := a.do("POST", "/wallets", map[string]any{"name": name})
	if res.status != http.StatusCreated {
		a.t.Fatalf("create wallet: %d %s", res.status, res.raw)
	}
	return int64(res.body["id"].(float64))
}

func (a *testAPI) topUp(id, amount int64) response {
	a.t.Helper()
	return a.do("POST", fmt.Sprintf("/wallets/%d/topups", id), map[string]any{"amount": amount})
}

func (a *testAPI) balance(id int64) int64 {
	a.t.Helper()
	res := a.do("GET", fmt.Sprintf("/wallets/%d", id), nil)
	if res.status != http.StatusOK {
		a.t.Fatalf("get wallet %d: %d %s", id, res.status, res.raw)
	}
	return int64(res.body["balance"].(float64))
}

// expectProblem checks the status and that the body is the standard error JSON.
func expectProblem(t *testing.T, res response, status int, detailContains string) {
	t.Helper()
	if res.status != status {
		t.Fatalf("expected %d, got %d: %s", status, res.status, res.raw)
	}
	if ct := res.header.Get("Content-Type"); ct != "application/problem+json" {
		t.Errorf("expected problem+json, got %q", ct)
	}
	if int(res.body["status"].(float64)) != status || res.body["title"] == "" {
		t.Errorf("bad problem body: %s", res.raw)
	}
	if detail, _ := res.body["detail"].(string); !strings.Contains(detail, detailContains) {
		t.Errorf("expected detail to contain %q, got %q", detailContains, detail)
	}
}

// allAtOnce makes concurrent requests really overlap. It locks a row the
// requests need, fires them, waits until n of them are queued on that lock in
// PostgreSQL, then lets them all go. Without the gate the first request often
// finishes before the others start, and a missing lock would go unnoticed.
func allAtOnce(t *testing.T, lockSQL string, args []any, n int, fire func()) {
	t.Helper()
	ctx := context.Background()
	gate, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gate.Exec(ctx, lockSQL, args...); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { fire(); close(done) }()
	if err := waitForLockWaiters(n); err != nil {
		_ = gate.Rollback(ctx)
		<-done
		t.Fatal(err)
	}
	if err := gate.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	<-done
}

// waitForLockWaiters waits until n sessions are queued on a lock in PostgreSQL.
// It asks on the pool, not inside a gate transaction (that one sees a frozen snapshot).
func waitForLockWaiters(n int) error {
	deadline := time.Now().Add(15 * time.Second)
	for {
		var waiting int
		if err := testPool.QueryRow(context.Background(), `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting); err != nil {
			return err
		}
		if waiting >= n {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("only %d of %d requests reached the lock", waiting, n)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// parallel runs fn n times at once and waits for all of them.
func parallel(n int, fn func(i int)) {
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { fn(i) })
	}
	wg.Wait()
}

// syncBuffer is a bytes.Buffer safe to write from several goroutines (the logger).
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
