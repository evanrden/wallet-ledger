# wallet-ledger

The backend of an e-wallet (like GoPay or OVO), written in Go with PostgreSQL. Users
top up their wallets, send money to each other, and get a notification for every
payment.

The point of the project is keeping money correct when things go wrong: two payments
at the same moment, a user tapping "Pay" twice, a phone retrying after a timeout, a
notification service that is down, a server stopped halfway.

- Go 1.27, standard library `net/http` (no web framework), [pgx](https://github.com/jackc/pgx) with plain SQL
- PostgreSQL 18
- 37 tests plus 48 table-driven cases, all against a real PostgreSQL that the tests
  download and start themselves
- CI on every push: `gofmt`, `go vet`, tests with the race detector, `govulncheck`, and
  a run of the real server that ends with Ctrl+C

## How the money works

**Double-entry ledger.** Money is never just added to a balance. Every payment is one
row in `transactions` plus two rows in `entries` that add up to zero:

| Payment | Entries |
|---|---|
| Ani tops up Rp 100,000 | Ani +100,000, Bank -100,000 |
| Ani sends Budi Rp 30,000 | Ani -30,000, Budi +30,000 |

Money can only move, so the sum of every entry ever written is zero. `GET /audit`
checks that, checks each transaction adds up, and checks each wallet's balance equals
the sum of its entries.

**The database enforces it, not just the Go code:**

- A trigger checks at `COMMIT` that each transaction adds up to zero with at least two
  entries. A half-written payment can't be saved.
- Entries are append-only: `UPDATE`, `DELETE` and `TRUNCATE` on them raise an error. A
  mistake is fixed with a new transaction that reverses it, like a bank does.
- A wallet's balance can't go below zero (`CHECK`).

Amounts are whole rupiah in `bigint`, never decimals. Limits are settings: a wallet
holds at most Rp 20,000,000, and one top-up or transfer moves at most Rp 10,000,000.
The limit checks are written as subtractions so they can't overflow.

## Concurrency

**Row locks.** A top-up or transfer locks the wallets it touches with
`SELECT ... FOR UPDATE` before reading the balance. Two payments on the same wallet
take turns, so the second sees the first one's result before checking the balance
and limits.

**Lock order.** A transfer locks both wallets, lowest id first, whichever way the
money goes. If A->B locked A then B while B->A locked B then A, each could hold one
wallet and wait for the other (a deadlock). With a fixed order the second transfer
simply waits.

**Busy means 503, not 500.** Each connection gives up on a row lock after 5 seconds,
and each request has a 10-second deadline. Lock timeouts, deadlocks, an exhausted
connection pool and an unreachable database all answer `503` with `Retry-After: 1`.

The concurrency tests make requests really overlap: the test locks a wallet row in
its own transaction, fires the requests, waits until PostgreSQL shows they are all
queued on that lock, then releases it. Without that gate the first request often
finishes before the others start, and a missing lock goes unnoticed.

## Idempotency keys

A transfer must carry an `Idempotency-Key` header (a top-up may). If the same request
arrives again with the same key, it gets the first answer back with
`Idempotent-Replayed: true`, and no money moves.

- The key is claimed in the same database transaction as the payment, so both are
  saved or neither is. A refused payment (not enough money) saves nothing, so the app
  can retry it later with the same key.
- If the duplicate arrives while the first is still running, PostgreSQL makes it wait
  on the key's unique index, then it replays the first answer.
- The same key with a different amount or receiver is refused (`422`). That is a bug
  in the app, not a retry.

## Notifications: outbox and worker

Each payment writes its notifications (`topup.received`, `transfer.sent`,
`transfer.received`) into a `notifications` table in the same transaction as the money.
A payment can't be saved without its notification, and a rolled-back payment never
sends one.

A background worker (goroutines next to the API) sends them to `NOTIFY_URL`:

- **Claiming:** one `UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED)`
  counts the attempt and moves `next_attempt_at` forward by a lease (attempt timeout
  plus 10 s). Other workers skip claimed rows. If a worker dies mid-send, the lease
  runs out and another worker picks the notification up.
- **Timeouts:** Go's default HTTP client never times out. Here every attempt has a
  5-second limit, so one slow receiver can't freeze the worker. Redirects are not
  followed.
- **Retries:** network errors, timeouts, `408`, `429` and `5xx` are retried after about
  1 s, 2 s, 4 s... up to 5 minutes, with random jitter so failures don't all retry at
  the same instant. After 8 attempts the notification is `dead`.
- **Dead letters:** other `4xx` and `3xx` answers won't fix themselves, so they go
  straight to `dead`. `GET /notifications?status=dead` lists them and
  `POST /notifications/{id}/retry` queues one again after a person fixes the problem
  (like Laravel's `failed_jobs`).
- **At least once:** if the worker crashes after the receiver got a notification but
  before it was marked sent, it is sent again. Every notification carries its id
  (`id` in the body and `X-Notification-Id`) so the receiver can ignore duplicates.
- **Shutdown:** Ctrl+C stops new HTTP requests, lets requests and deliveries already
  in progress finish, then exits.

## API

Errors use one JSON shape (`application/problem+json`): `{"status", "title", "detail"}`.
`400` is a malformed request, `404` an unknown wallet or URL, `422` a broken business
rule, `503` busy or unavailable.

| Method and path | What it does |
|---|---|
| `POST /wallets` | Open a wallet: `{"name": "Ani"}` |
| `GET /wallets/{id}` | Wallet with its balance |
| `POST /wallets/{id}/topups` | Top up: `{"amount": 100000}`, optional `Idempotency-Key` |
| `POST /transfers` | Pay another wallet: `{"from_wallet_id", "to_wallet_id", "amount", "note"}`, `Idempotency-Key` required |
| `GET /wallets/{id}/entries?limit=50` | History, newest first, with the other wallet and the note |
| `GET /audit` | Does all the money add up? |
| `GET /notifications?status=dead` | Outbox by status (`dead`, `pending`, `sent`) |
| `POST /notifications/{id}/retry` | Queue a dead notification again |
| `GET /health` | `200` when the database answers |

```bash
curl -X POST localhost:8080/transfers \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: 6f1c2e4a-9b7d-4c1e-8f3a-2d5b6c7e8f90' \
  -d '{"from_wallet_id": 2, "to_wallet_id": 3, "amount": 30000, "note": "makan siang"}'
```

```json
{"transaction_id": 2, "from_wallet_id": 2, "to_wallet_id": 3, "amount": 30000,
 "note": "makan siang", "balance": 70000}
```

The sender sees only their own new balance. The receiver's balance is in the
receiver's own notification.

## Run it

Tests (downloads PostgreSQL 18 the first time; no Docker or PostgreSQL install needed):

```bash
go test ./...
```

Try the API locally:

```bash
go run ./cmd/localdb        # private PostgreSQL on port 5433, Ctrl+C to stop
DATABASE_URL='postgres://postgres:postgres@localhost:5433/wallet?sslmode=disable' \
NOTIFY_URL='http://localhost:3099/hook' go run ./cmd/server
```

| Setting | Default |
|---|---|
| `DATABASE_URL` | required; the database must be UTF-8 |
| `PORT` | `8080` |
| `MAX_BALANCE`, `MAX_TOPUP`, `MAX_TRANSFER` | `20000000`, `10000000`, `10000000` |
| `NOTIFY_URL` | none; without it notifications wait in the outbox |

Bad settings stop the server at start, not on the first request.

## Bugs found while building it

- **WIN1252 database.** On Windows, PostgreSQL's `initdb` defaulted to WIN1252. The
  first run of the real server showed it. The driver then also talked WIN1252, so text
  was stored as unconverted bytes: `upper('café')` gave `CAFé`, and a 40-character
  Chinese name would count as 120 characters against the 100-character limit (a `500`).
  Fix: the connection always uses UTF-8, the server refuses to start on a non-UTF-8
  database, and tests cover 100-character Chinese names and 140-emoji notes.
- **A test helper raced with itself.** The first version of the "send with an
  idempotency key" helper swapped the shared HTTP handler, which breaks when tests send
  requests in parallel. Caught before the first run; the helper now passes headers per
  request.
- **A leftover test database.** A deliberately broken build crashed the test program
  before it could stop its PostgreSQL. Found by checking for leftover processes after
  each run.

Every protection above was checked by removing it and confirming a test fails: the row
locks, the lock order, the idempotency claim and its request check, the zero-sum and
append-only triggers, the balance limit, the HTTP timeout, the lease, the redirect and
`4xx` rules, the attempt limit, the shutdown wait, and the UTF-8 check.

## Not included

- **Authentication.** Anyone who can reach the API can move money from any wallet. In
  a real service `from_wallet_id` would come from the logged-in user's token, and the
  admin endpoints would be internal only.
- **Cleanup.** Idempotency keys and sent notifications are kept forever; a real service
  would expire keys after a day or so and archive old notifications.
- **Ordering.** Notifications can arrive out of order (retries, parallel delivery);
  each carries `created_at`.

## Layout

| Path | What it is | Laravel equivalent |
|---|---|---|
| `migrations/*.sql` | Tables, constraints, triggers | migrations |
| `internal/db` | Connection pool, migration runner, UTF-8 check | `config/database.php`, `artisan migrate` |
| `internal/wallet/wallet.go` | Wallets, top-ups, history | service classes |
| `internal/wallet/transfer.go`, `idempotency.go` | Transfers and idempotency keys | service classes |
| `internal/wallet/notifier.go` | Outbox worker, dead letters | queue worker, `failed_jobs` |
| `internal/wallet/http.go` | Routes, JSON input, error format | routes, controllers, Form Requests |
| `internal/wallet/*_test.go` | Tests on a real PostgreSQL | `tests/Feature` |
| `cmd/server` | The API server | `public/index.php` |
| `cmd/localdb` | Private PostgreSQL for trying it out | Herd / Sail database |
| `scripts/smoke.sh` | CI run of the real server | |

## License

MIT
