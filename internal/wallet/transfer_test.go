package wallet

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	mrand "math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func newKey() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// send posts a transfer with the given Idempotency-Key ("" sends none).
func (a *testAPI) send(key string, body map[string]any) response {
	a.t.Helper()
	return a.doWithKey("POST", "/transfers", key, body)
}

func (a *testAPI) transfer(from, to, amount int64) response {
	a.t.Helper()
	return a.send(newKey(), map[string]any{"from_wallet_id": from, "to_wallet_id": to, "amount": amount})
}

func (a *testAPI) doWithKey(method, path, key string, body any) response {
	a.t.Helper()
	if key == "" {
		return a.do(method, path, body)
	}
	return a.request(method, path, body, map[string]string{"Idempotency-Key": key})
}

func (a *testAPI) fundedWallet(name string, amount int64) int64 {
	a.t.Helper()
	id := a.createWallet(name)
	if amount > 0 {
		if res := a.topUp(id, amount); res.status != http.StatusCreated {
			a.t.Fatalf("funding %s: %d %s", name, res.status, res.raw)
		}
	}
	return id
}

func TestTransferMovesMoney(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	ani := api.fundedWallet("Ani", 100_000)
	budi := api.fundedWallet("Budi", 0)

	res := api.send(newKey(), map[string]any{
		"from_wallet_id": ani, "to_wallet_id": budi, "amount": 30_000, "note": "  makan siang  ",
	})
	if res.status != http.StatusCreated {
		t.Fatalf("%d %s", res.status, res.raw)
	}
	if res.body["balance"].(float64) != 70_000 || res.body["note"] != "makan siang" {
		t.Errorf("unexpected answer: %s", res.raw)
	}
	// The sender sees their own balance, never the receiver's: these fields only.
	var fields []string
	for k := range res.body {
		fields = append(fields, k)
	}
	slices.Sort(fields)
	if got := strings.Join(fields, ","); got != "amount,balance,from_wallet_id,note,to_wallet_id,transaction_id" {
		t.Errorf("answer fields: %s", got)
	}
	if api.balance(ani) != 70_000 || api.balance(budi) != 30_000 {
		t.Errorf("balances: Ani %d, Budi %d", api.balance(ani), api.balance(budi))
	}

	// Each side's history shows the other wallet and the note.
	for _, c := range []struct {
		wallet, other int64
		amount        float64
	}{{ani, budi, -30_000}, {budi, ani, 30_000}} {
		res := api.do("GET", fmt.Sprintf("/wallets/%d/entries?limit=1", c.wallet), nil)
		e := res.body["entries"].([]any)[0].(map[string]any)
		if e["kind"] != "transfer" || e["amount"].(float64) != c.amount ||
			int64(e["counterparty_wallet_id"].(float64)) != c.other || e["note"] != "makan siang" {
			t.Errorf("wallet %d history: %s", c.wallet, res.raw)
		}
	}
	// A top-up's other side is the bank, which isn't a wallet: no counterparty.
	res = api.do("GET", fmt.Sprintf("/wallets/%d/entries", ani), nil)
	last := res.body["entries"].([]any)[1].(map[string]any)
	if last["kind"] != "topup" || last["counterparty_wallet_id"] != nil {
		t.Errorf("top-up entry: %v", last)
	}
}

func TestTransferRefusals(t *testing.T) {
	api := newAPI(t, Limits{MaxBalance: 1_000_000, MaxTopUp: 1_000_000, MaxTransfer: 500_000})
	ani := api.fundedWallet("Ani", 100_000)
	budi := api.fundedWallet("Budi", 990_000)
	cici := api.fundedWallet("Cici", 0)
	body := func(from, to any, amount any) map[string]any {
		return map[string]any{"from_wallet_id": from, "to_wallet_id": to, "amount": amount}
	}
	cases := []struct {
		name   string
		key    string
		body   map[string]any
		status int
		detail string
	}{
		{"no idempotency key", "", body(ani, cici, 1_000), 400, "Idempotency-Key"},
		{"key too short", "abc", body(ani, cici, 1_000), 400, "8 to 100"},
		{"key with spaces", "has spaces in it", body(ani, cici, 1_000), 400, "8 to 100"},
		{"to itself", newKey(), body(ani, ani, 1_000), 400, "itself"},
		{"zero", newKey(), body(ani, cici, 0), 400, "at least 1"},
		{"negative", newKey(), body(ani, cici, -1_000), 400, "at least 1"},
		{"missing amount", newKey(), map[string]any{"from_wallet_id": ani, "to_wallet_id": cici}, 400, "amount is required"},
		{"missing receiver", newKey(), map[string]any{"from_wallet_id": ani, "amount": 1}, 400, "to_wallet_id is required"},
		{"wallet id zero", newKey(), body(ani, 0, 1_000), 400, "positive"},
		{"receiver doesn't exist", newKey(), body(ani, 999999999999, 1_000), 404, "999999999999"},
		{"sender doesn't exist", newKey(), body(999999999999, cici, 1_000), 404, "999999999999"},
		{"to the bank account", newKey(), body(ani, api.svc.bankID, 1_000), 404, ""},
		{"not enough money", newKey(), body(ani, cici, 100_001), 422, "has Rp 100000, not enough"},
		{"over the transfer limit", newKey(), body(budi, cici, 500_001), 422, "at most Rp 500000"},
		{"receiver would go over the balance limit", newKey(), body(ani, budi, 20_000), 422, "can't take this amount"},
		{"note with a line break", newKey(), map[string]any{"from_wallet_id": ani, "to_wallet_id": cici, "amount": 1, "note": "a\nb"}, 400, "control characters"},
		{"note too long", newKey(), map[string]any{"from_wallet_id": ani, "to_wallet_id": cici, "amount": 1, "note": strings.Repeat("x", 141)}, 400, "140"},
		{"amount as text", newKey(), body(ani, cici, "1000"), 400, "whole number"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			expectProblem(t, api.send(c.key, c.body), c.status, c.detail)
		})
	}
	if api.balance(ani) != 100_000 || api.balance(budi) != 990_000 || api.balance(cici) != 0 {
		t.Error("a refused transfer changed a balance")
	}
	// The "receiver is full" message must not reveal how much the receiver has.
	res := api.send(newKey(), body(ani, budi, 20_000))
	if strings.Contains(res.raw, "990000") {
		t.Errorf("leaks the receiver's balance: %s", res.raw)
	}
}

func TestSameKeyTwiceTransfersOnce(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	ani := api.fundedWallet("Ani", 100_000)
	budi := api.fundedWallet("Budi", 0)
	key := newKey()
	body := map[string]any{"from_wallet_id": ani, "to_wallet_id": budi, "amount": 25_000}

	first := api.send(key, body)
	second := api.send(key, body)
	if first.status != 201 || second.status != 201 {
		t.Fatalf("got %d and %d", first.status, second.status)
	}
	if first.header.Get("Idempotent-Replayed") != "" || second.header.Get("Idempotent-Replayed") != "true" {
		t.Errorf("only the second answer should be marked as replayed")
	}
	if first.raw != second.raw {
		t.Errorf("the replay should be the same answer:\n%s\n%s", first.raw, second.raw)
	}
	if api.balance(ani) != 75_000 || api.balance(budi) != 25_000 {
		t.Errorf("money moved more than once: Ani %d, Budi %d", api.balance(ani), api.balance(budi))
	}

	// The same key for a different payment is a mistake, not a retry.
	changed := map[string]any{"from_wallet_id": ani, "to_wallet_id": budi, "amount": 99}
	expectProblem(t, api.send(key, changed), 422, "already used for a different request")
	if api.balance(ani) != 75_000 {
		t.Error("the mismatched request moved money")
	}
}

func TestRefusedTransferCanBeRetriedWithTheSameKey(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	ani := api.fundedWallet("Ani", 10_000)
	budi := api.fundedWallet("Budi", 0)
	key := newKey()
	body := map[string]any{"from_wallet_id": ani, "to_wallet_id": budi, "amount": 50_000}

	expectProblem(t, api.send(key, body), 422, "not enough")
	api.topUp(ani, 40_000)
	if res := api.send(key, body); res.status != 201 || res.header.Get("Idempotent-Replayed") != "" {
		t.Fatalf("retry after topping up should pay: %d %s", res.status, res.raw)
	}
	if api.balance(budi) != 50_000 {
		t.Errorf("Budi has %d", api.balance(budi))
	}
}

func TestTopUpWithKeyIsIdempotent(t *testing.T) {
	api := newAPI(t, DefaultLimits)
	id := api.createWallet("Dina")
	key := newKey()
	path := fmt.Sprintf("/wallets/%d/topups", id)
	a := api.doWithKey("POST", path, key, map[string]any{"amount": 15_000})
	b := api.doWithKey("POST", path, key, map[string]any{"amount": 15_000})
	if a.status != 201 || b.status != 201 || b.header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("%d / %d %v", a.status, b.status, b.header)
	}
	if api.balance(id) != 15_000 {
		t.Errorf("balance %d, want 15000", api.balance(id))
	}
	expectProblem(t, api.doWithKey("POST", path, key, map[string]any{"amount": 16_000}), 422, "different request")
	// Keys are per kind of request: the same key on a transfer is a different key.
	other := api.fundedWallet("Other", 0)
	if res := api.send(key, map[string]any{"from_wallet_id": id, "to_wallet_id": other, "amount": 1}); res.status != 201 {
		t.Errorf("transfer with a key used for a top-up: %d %s", res.status, res.raw)
	}
}

func TestDuplicateTransfersAtTheSameMomentPayOnce(t *testing.T) {
	// The phone sends the same payment twice, a few milliseconds apart. The gate
	// holds Ani's wallet so both requests are in flight together: the first waits
	// for the wallet, the second waits behind the first one's key.
	api := newAPI(t, DefaultLimits)
	ani := api.fundedWallet("Ani", 100_000)
	budi := api.fundedWallet("Budi", 0)
	key := newKey()
	body := map[string]any{"from_wallet_id": ani, "to_wallet_id": budi, "amount": 40_000}

	var results [2]response
	allAtOnce(t, `SELECT 1 FROM accounts WHERE id = $1 FOR UPDATE`, []any{ani}, 2, func() {
		parallel(2, func(i int) { results[i] = api.send(key, body) })
	})
	replays := 0
	for _, r := range results {
		if r.status != 201 {
			t.Fatalf("%d %s", r.status, r.raw)
		}
		if r.header.Get("Idempotent-Replayed") == "true" {
			replays++
		}
	}
	if replays != 1 || results[0].body["transaction_id"] != results[1].body["transaction_id"] {
		t.Errorf("want one payment and one replay of it, got %d replays", replays)
	}
	if api.balance(ani) != 60_000 || api.balance(budi) != 40_000 {
		t.Errorf("paid twice? Ani %d, Budi %d", api.balance(ani), api.balance(budi))
	}
}

func TestSimultaneousTransfersCannotOverdraw(t *testing.T) {
	// Ani has Rp 100,000 and five Rp 30,000 payments arrive together: exactly
	// three can go through.
	api := newAPI(t, DefaultLimits)
	ani := api.fundedWallet("Ani", 100_000)
	budi := api.fundedWallet("Budi", 0)

	var ok, refused atomic.Int32
	allAtOnce(t, `SELECT 1 FROM accounts WHERE id = $1 FOR UPDATE`, []any{ani}, 5, func() {
		parallel(5, func(int) {
			switch res := api.transfer(ani, budi, 30_000); res.status {
			case 201:
				ok.Add(1)
			case 422:
				refused.Add(1)
			default:
				t.Errorf("unexpected %d %s", res.status, res.raw)
			}
		})
	})
	if ok.Load() != 3 || refused.Load() != 2 {
		t.Errorf("%d ok, %d refused; want 3 and 2", ok.Load(), refused.Load())
	}
	if api.balance(ani) != 10_000 || api.balance(budi) != 90_000 {
		t.Errorf("Ani %d, Budi %d", api.balance(ani), api.balance(budi))
	}
}

func TestOppositeTransfersAtTheSameMomentDontDeadlock(t *testing.T) {
	// A->B and B->A at the same moment. If each locked its own sender first, A->B
	// would hold A and wait for B while B->A held B and waited for A: a deadlock,
	// and PostgreSQL would cancel one of them. Locking the lower id first makes the
	// second one wait its turn instead.
	api := newAPI(t, DefaultLimits)
	a := api.fundedWallet("A", 100_000)
	b := api.fundedWallet("B", 100_000) // created second, so a < b
	ctx := context.Background()

	gate, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gate.Exec(ctx, `SELECT 1 FROM accounts WHERE id = $1 FOR UPDATE`, a); err != nil {
		t.Fatal(err)
	}
	var aToB, bToA response
	var wg sync.WaitGroup
	wg.Go(func() { aToB = api.transfer(a, b, 10_000) })
	if err := waitForLockWaiters(1); err != nil { // A->B is waiting for A
		t.Fatal(err)
	}
	wg.Go(func() { bToA = api.transfer(b, a, 20_000) })
	if err := waitForLockWaiters(2); err != nil { // B->A is waiting too
		t.Fatal(err)
	}
	if err := gate.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	if aToB.status != 201 || bToA.status != 201 {
		t.Fatalf("A->B: %d %s\nB->A: %d %s", aToB.status, aToB.raw, bToA.status, bToA.raw)
	}
	if api.balance(a) != 110_000 || api.balance(b) != 90_000 {
		t.Errorf("A %d, B %d", api.balance(a), api.balance(b))
	}
}

func TestManyRandomTransfersKeepTheTotal(t *testing.T) {
	// Five wallets with Rp 1,000,000 each, 60 random transfers between them all at
	// once. Whatever happens, the five balances must still add up to Rp 5,000,000,
	// and nothing may fail with a 5xx (a deadlock would show up as a 503).
	api := newAPI(t, DefaultLimits)
	var ids []int64
	for i := range 5 {
		ids = append(ids, api.fundedWallet(fmt.Sprintf("W%d", i), 1_000_000))
	}
	rng := mrand.New(mrand.NewPCG(42, 7))
	type move struct{ from, to, amount int64 }
	moves := make([]move, 60)
	for i := range moves {
		from := rng.IntN(5)
		to := (from + 1 + rng.IntN(4)) % 5
		moves[i] = move{ids[from], ids[to], int64(1 + rng.IntN(400_000))}
	}

	var ok atomic.Int32
	parallel(len(moves), func(i int) {
		m := moves[i]
		res := api.transfer(m.from, m.to, m.amount)
		switch {
		case res.status == 201:
			ok.Add(1)
		case res.status == 422: // not enough money at that moment: fine
		default:
			t.Errorf("transfer %d: %d %s", i, res.status, res.raw)
		}
	})
	var total int64
	for _, id := range ids {
		total += api.balance(id)
	}
	if total != 5_000_000 {
		t.Errorf("total is %d, want 5000000", total)
	}
	if ok.Load() < 20 {
		t.Errorf("only %d transfers went through; the test isn't exercising much", ok.Load())
	}
}
