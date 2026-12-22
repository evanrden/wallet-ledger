package wallet

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/evanrden/wallet-ledger/internal/db"
)

func TestMigrationsRunOnceEvenWhenStartedTogether(t *testing.T) {
	ctx := context.Background()
	applied, err := db.Migrate(ctx, testPool)
	if err != nil || len(applied) != 0 {
		t.Fatalf("second run should apply nothing, got %v, %v", applied, err)
	}
	// Three servers starting at the same moment.
	var errs atomic.Int32
	parallel(3, func(int) {
		applied, err := db.Migrate(ctx, testPool)
		if err != nil || len(applied) != 0 {
			errs.Add(1)
		}
	})
	if errs.Load() != 0 {
		t.Fatal("parallel migration runs applied something or failed")
	}
}

func TestCreateAndGetWallet(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	res := api.do("POST", "/wallets", map[string]any{"name": "  Budi Santoso  "})
	if res.status != http.StatusCreated {
		t.Fatalf("got %d: %s", res.status, res.raw)
	}
	id := int64(res.body["id"].(float64))
	if res.body["name"] != "Budi Santoso" || res.body["balance"].(float64) != 0 {
		t.Errorf("unexpected wallet: %s", res.raw)
	}
	if loc := res.header.Get("Location"); loc != fmt.Sprintf("/wallets/%d", id) {
		t.Errorf("Location header: %q", loc)
	}
	got := api.do("GET", fmt.Sprintf("/wallets/%d", id), nil)
	if got.status != http.StatusOK || got.body["name"] != "Budi Santoso" {
		t.Errorf("get: %d %s", got.status, got.raw)
	}
}

func TestCreateWalletRefusesBadBodies(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	cases := []struct {
		name, body string
		status     int
		detail     string
	}{
		{"missing name", `{}`, 400, "name is required"},
		{"blank name", `{"name": "   "}`, 400, "must not be blank"},
		{"name too long", fmt.Sprintf(`{"name": %q}`, strings.Repeat("a", 101)), 400, "at most 100"},
		{"name with a line break", `{"name": "Budi\nSantoso"}`, 400, "control characters"},
		{"name is a number", `{"name": 5}`, 400, "name has the wrong type"},
		{"unknown field", `{"name": "a", "balance": 999999}`, 400, "unknown field"},
		{"not json", `name=a`, 400, "not valid JSON"},
		{"two objects", `{"name": "a"}{"name": "b"}`, 400, "single JSON object"},
		{"empty body", ``, 400, "empty"},
		{"body too big", fmt.Sprintf(`{"name": %q}`, strings.Repeat("a", 70_000)), 413, "at most"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			expectProblem(t, api.do("POST", "/wallets", c.body), c.status, c.detail)
		})
	}
	t.Run("not sent as JSON", func(t *testing.T) {
		req := api.do("POST", "/wallets", nil) // no body, no Content-Type
		expectProblem(t, req, 415, "Content-Type")
	})
}

func TestUnknownWalletsAre404(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	for _, path := range []string{
		"/wallets/999999999999",
		"/wallets/0",
		"/wallets/-1",
		"/wallets/abc",
		"/wallets/1.5",
		"/wallets/99999999999999999999999999",
		fmt.Sprintf("/wallets/%d", api.svc.bankID), // the bank account is not a wallet
	} {
		expectProblem(t, api.do("GET", path, nil), 404, "")
	}
	expectProblem(t, api.topUp(999999999999, 1000), 404, "")
	expectProblem(t, api.topUp(api.svc.bankID, 1000), 404, "")
	expectProblem(t, api.do("GET", "/wallets/999999999999/entries", nil), 404, "")
}

func TestUnknownRoutesGetJSONErrors(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	expectProblem(t, api.do("GET", "/nope", nil), 404, "no such endpoint")
	res := api.do("DELETE", "/wallets/1", nil)
	expectProblem(t, res, 405, "DELETE is not allowed")
	if allow := res.header.Get("Allow"); !strings.Contains(allow, "GET") {
		t.Errorf("Allow header: %q", allow)
	}
}

func TestTopUpWritesTwoEntriesThatAddUpToZero(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	id := api.createWallet("Siti")

	res := api.topUp(id, 50_000)
	if res.status != http.StatusCreated || res.body["balance"].(float64) != 50_000 {
		t.Fatalf("top-up: %d %s", res.status, res.raw)
	}
	txID := int64(res.body["transaction_id"].(float64))

	// In the database: one transaction, two entries, +50,000 and -50,000.
	rows, err := testPool.Query(context.Background(),
		`SELECT account_id, amount FROM entries WHERE transaction_id = $1 ORDER BY amount DESC`, txID)
	if err != nil {
		t.Fatal(err)
	}
	type line struct{ Account, Amount int64 }
	lines, err := pgx.CollectRows(rows, pgx.RowToStructByPos[line])
	if err != nil {
		t.Fatal(err)
	}
	want := []line{{id, 50_000}, {api.svc.bankID, -50_000}}
	if fmt.Sprint(lines) != fmt.Sprint(want) {
		t.Errorf("entries: got %v, want %v", lines, want)
	}

	api.topUp(id, 25_000)
	if b := api.balance(id); b != 75_000 {
		t.Errorf("balance: got %d, want 75000", b)
	}
}

func TestTopUpRefusesBadAmounts(t *testing.T) {
	api := newAPI(t, Limits{MaxBalance: 1_000_000, MaxTopUp: 500_000, MaxTransfer: 500_000})
	id := api.createWallet("Andi")
	path := fmt.Sprintf("/wallets/%d/topups", id)
	cases := []struct {
		name, body string
		status     int
		detail     string
	}{
		{"zero", `{"amount": 0}`, 400, "at least 1"},
		{"negative", `{"amount": -5000}`, 400, "at least 1"},
		{"decimal", `{"amount": 1.5}`, 400, "whole number"},
		{"string", `{"amount": "1000"}`, 400, "whole number"},
		{"bigger than int64", `{"amount": 99999999999999999999}`, 400, "whole number"},
		{"missing", `{}`, 400, "amount is required"},
		{"null", `{"amount": null}`, 400, "amount is required"},
		{"over the top-up limit", `{"amount": 500001}`, 422, "at most Rp 500000"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			expectProblem(t, api.do("POST", path, c.body), c.status, c.detail)
		})
	}
	if b := api.balance(id); b != 0 {
		t.Errorf("refused top-ups changed the balance to %d", b)
	}
}

func TestTopUpRespectsTheBalanceLimit(t *testing.T) {
	api := newAPI(t, Limits{MaxBalance: 100_000, MaxTopUp: 100_000, MaxTransfer: 100_000})
	id := api.createWallet("Rina")
	if res := api.topUp(id, 60_000); res.status != http.StatusCreated {
		t.Fatalf("first top-up: %d %s", res.status, res.raw)
	}
	expectProblem(t, api.topUp(id, 50_000), 422, "at most Rp 100000")
	if res := api.topUp(id, 40_000); res.status != http.StatusCreated {
		t.Fatalf("top-up to exactly the limit should work: %d %s", res.status, res.raw)
	}
	if b := api.balance(id); b != 100_000 {
		t.Errorf("balance: got %d, want 100000", b)
	}
}

func TestSimultaneousTopUpsCannotPassTheBalanceLimit(t *testing.T) {
	// 8 top-ups of Rp 3,000,000 arrive at the same moment; the limit is Rp 20,000,000,
	// so exactly 6 may go through. Without the row lock, each would read balance 0,
	// all 8 would pass the check, and the wallet would end at Rp 24,000,000.
	api := newAPI(t, Limits{MaxBalance: 20_000_000, MaxTopUp: 10_000_000, MaxTransfer: 10_000_000})
	id := api.createWallet("Dewi")

	var ok, refused, other atomic.Int32
	allAtOnce(t, `SELECT 1 FROM accounts WHERE id = $1 FOR UPDATE`, []any{id}, 8, func() {
		parallel(8, func(int) {
			switch res := api.topUp(id, 3_000_000); res.status {
			case http.StatusCreated:
				ok.Add(1)
			case http.StatusUnprocessableEntity:
				refused.Add(1)
			default:
				other.Add(1)
				t.Errorf("unexpected %d: %s", res.status, res.raw)
			}
		})
	})
	if ok.Load() != 6 || refused.Load() != 2 || other.Load() != 0 {
		t.Errorf("got %d ok, %d refused, %d other; want 6 ok, 2 refused", ok.Load(), refused.Load(), other.Load())
	}
	if b := api.balance(id); b != 18_000_000 {
		t.Errorf("balance: got %d, want 18000000", b)
	}
}

func TestEntriesNewestFirst(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	id := api.createWallet("Yusuf")
	for _, amount := range []int64{1_000, 2_000, 3_000} {
		api.topUp(id, amount)
	}
	res := api.do("GET", fmt.Sprintf("/wallets/%d/entries?limit=2", id), nil)
	if res.status != http.StatusOK {
		t.Fatalf("%d %s", res.status, res.raw)
	}
	entries := res.body["entries"].([]any)
	if len(entries) != 2 {
		t.Fatalf("want 2 entries, got %d", len(entries))
	}
	first, second := entries[0].(map[string]any), entries[1].(map[string]any)
	if first["amount"].(float64) != 3_000 || second["amount"].(float64) != 2_000 || first["kind"] != "topup" {
		t.Errorf("wrong order or content: %s", res.raw)
	}

	empty := api.createWallet("Kosong")
	res = api.do("GET", fmt.Sprintf("/wallets/%d/entries", empty), nil)
	if res.status != http.StatusOK || !strings.Contains(res.raw, `"entries":[]`) {
		t.Errorf("an empty wallet should list [], got %s", res.raw)
	}
	for _, bad := range []string{"0", "501", "abc", "-1"} {
		expectProblem(t, api.do("GET", fmt.Sprintf("/wallets/%d/entries?limit=%s", id, bad), nil), 400, "limit")
	}
}

// The database itself refuses broken money, even if the Go code had a bug.
// Each check runs in a transaction that is rolled back, so nothing is kept.
func TestDatabaseRefusesBrokenLedgerData(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	id := api.createWallet("Guard")
	api.topUp(id, 10_000)
	ctx := context.Background()

	inRolledBackTx := func(t *testing.T, fn func(tx pgx.Tx) error) error {
		t.Helper()
		tx, err := testPool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		return fn(tx)
	}
	expectCode := func(t *testing.T, err error, code string) {
		t.Helper()
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != code {
			t.Fatalf("expected PostgreSQL error %s, got %v", code, err)
		}
	}

	t.Run("a transaction that doesn't add up can't be committed", func(t *testing.T) {
		tx, err := testPool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		var txID int64
		if err := tx.QueryRow(ctx, `INSERT INTO transactions (kind) VALUES ('topup') RETURNING id`).Scan(&txID); err != nil {
			t.Fatal(err)
		}
		// Money appears from nowhere: +5,000 with no matching -5,000.
		if _, err := tx.Exec(ctx, `INSERT INTO entries (transaction_id, account_id, amount) VALUES ($1, $2, 5000)`, txID, id); err != nil {
			t.Fatal(err)
		}
		expectCode(t, tx.Commit(ctx), "23514")
	})
	t.Run("entries can't be edited", func(t *testing.T) {
		err := inRolledBackTx(t, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `UPDATE entries SET amount = amount * 2 WHERE account_id = $1`, id)
			return err
		})
		expectCode(t, err, "23001")
	})
	t.Run("entries can't be deleted", func(t *testing.T) {
		err := inRolledBackTx(t, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `DELETE FROM entries WHERE account_id = $1`, id)
			return err
		})
		expectCode(t, err, "23001")
	})
	t.Run("a wallet can't go below zero", func(t *testing.T) {
		err := inRolledBackTx(t, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `UPDATE accounts SET balance = -1 WHERE id = $1`, id)
			return err
		})
		expectCode(t, err, "23514")
	})
	t.Run("an entry of zero is refused", func(t *testing.T) {
		err := inRolledBackTx(t, func(tx pgx.Tx) error {
			var txID int64
			if err := tx.QueryRow(ctx, `INSERT INTO transactions (kind) VALUES ('topup') RETURNING id`).Scan(&txID); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO entries (transaction_id, account_id, amount) VALUES ($1, $2, 0)`, txID, id)
			return err
		})
		expectCode(t, err, "23514")
	})
	t.Run("a user wallet must have a balance and no code", func(t *testing.T) {
		err := inRolledBackTx(t, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO accounts (kind, name) VALUES ('user', 'No balance')`)
			return err
		})
		expectCode(t, err, "23514")
	})
}

// The audit spots broken data. The breakage is made inside a transaction that
// is never committed, and the audit runs inside that same transaction.
func TestAuditFindsProblems(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	id := api.createWallet("Audit")
	api.topUp(id, 10_000)

	res := api.do("GET", "/audit", nil)
	if res.status != http.StatusOK || res.body["ok"] != true {
		t.Fatalf("clean ledger should pass: %s", res.raw)
	}

	ctx := context.Background()
	tx, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)

	// 1. The cached balance drifts from the entries.
	if _, err := tx.Exec(ctx, `UPDATE accounts SET balance = balance + 1 WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	// 2. A transaction with only one entry (allowed until COMMIT, which never comes).
	var oneSided int64
	if err := tx.QueryRow(ctx, `INSERT INTO transactions (kind) VALUES ('topup') RETURNING id`).Scan(&oneSided); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO entries (transaction_id, account_id, amount) VALUES ($1, $2, 7)`, oneSided, api.svc.bankID); err != nil {
		t.Fatal(err)
	}

	report, err := auditWith(ctx, tx)
	if err != nil {
		t.Fatal(err)
	}
	all := strings.Join(report.Problems, "\n")
	for _, want := range []string{
		"all entries add up to 7, not 0",
		fmt.Sprintf("transaction %d: entries add up to 7 over 1 line(s)", oneSided),
		fmt.Sprintf("wallet %d: balance says 10001 but its entries add up to 10000", id),
	} {
		if !strings.Contains(all, want) {
			t.Errorf("audit missed %q; it said:\n%s", want, all)
		}
	}
	if report.OK {
		t.Error("audit should not be OK")
	}
}

func TestDatabaseDownGives503NotA500(t *testing.T) {
	// A pool pointing at a port where nothing listens: every query fails to connect.
	port, err := freePort()
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(context.Background(),
		fmt.Sprintf("postgres://postgres:postgres@127.0.0.1:%d/wallet?sslmode=disable&connect_timeout=2", port))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	logs := &syncBuffer{}
	svc := &Service{pool: pool, limits: DefaultLimits, bankID: 1,
		log: slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn}))}
	h := svc.Routes()
	for _, path := range []string{"/wallets/1", "/audit", "/health"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Errorf("%s: got %d %s, want 503", path, rec.Code, rec.Body.String())
		}
	}
	if logs.String() != "" {
		t.Errorf("an outage is not a bug; nothing should be logged as an error:\n%s", logs.String())
	}
}

func TestAnyLanguageAndEmojiWork(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	a := api.fundedWallet("Siti Nurhaliza 🌸", 50_000)
	b := api.createWallet("王小明 / محمد")
	res := api.send(newKey(), map[string]any{"from_wallet_id": a, "to_wallet_id": b, "amount": 1_000, "note": "makan siang 🍜"})
	if res.status != http.StatusCreated || res.body["note"] != "makan siang 🍜" {
		t.Fatalf("%d %s", res.status, res.raw)
	}
	got := api.do("GET", fmt.Sprintf("/wallets/%d", b), nil)
	if got.body["name"] != "王小明 / محمد" {
		t.Errorf("name came back as %v", got.body["name"])
	}
	// Limits count characters, not bytes: 100 Chinese characters (300 bytes) is
	// a valid name, and a 140-emoji note (560 bytes) is a valid note.
	long := strings.Repeat("王", 100)
	res = api.do("POST", "/wallets", map[string]any{"name": long})
	if res.status != http.StatusCreated || res.body["name"] != long {
		t.Errorf("100-character name: %d %s", res.status, res.raw)
	}
	res = api.send(newKey(), map[string]any{"from_wallet_id": a, "to_wallet_id": b, "amount": 1, "note": strings.Repeat("🍜", 140)})
	if res.status != http.StatusCreated {
		t.Errorf("140-emoji note: %d %s", res.status, res.raw)
	}
}

func TestServerRefusesANonUTF8Database(t *testing.T) {
	ctx := context.Background()
	if _, err := testPool.Exec(ctx, `DROP DATABASE IF EXISTS latin_db`); err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx,
		`CREATE DATABASE latin_db TEMPLATE template0 ENCODING 'LATIN1' LC_COLLATE 'C' LC_CTYPE 'C'`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = testPool.Exec(ctx, `DROP DATABASE IF EXISTS latin_db WITH (FORCE)`) })
	pool, err := db.Open(ctx, strings.Replace(testURL, "/wallet?", "/latin_db?", 1))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := db.CheckUTF8(ctx, pool); err == nil || !strings.Contains(err.Error(), "LATIN1") {
		t.Errorf("want a clear refusal, got %v", err)
	}
}

func TestHealth(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	if res := api.do("GET", "/health", nil); res.status != http.StatusOK || res.body["status"] != "ok" {
		t.Errorf("health: %d %s", res.status, res.raw)
	}
}

func TestBadLimitsStopTheService(t *testing.T) {
	for _, l := range []Limits{{0, 1, 1}, {100, 0, 1}, {100, 1, 0}, {100, 200, 1}, {100, 1, 200}, {-1, -1, -1}} {
		if _, err := New(context.Background(), testPool, l, nil); err == nil {
			t.Errorf("limits %+v should be refused", l)
		}
	}
}
