// Package wallet is the e-wallet: user wallets, top-ups, and the double-entry
// ledger behind them.
package wallet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrNotFound means the wallet doesn't exist (the API answers 404).
var ErrNotFound = errors.New("not found")

// InputError is a request that is wrong on its face, like a negative amount (400).
type InputError struct{ Msg string }

func (e *InputError) Error() string { return e.Msg }

// RuleError is a valid request that breaks a business rule, like going over the
// balance limit (422).
type RuleError struct{ Msg string }

func (e *RuleError) Error() string { return e.Msg }

// Limits are the money rules. Indonesian e-wallets cap how much a wallet can hold;
// here both limits are settings.
type Limits struct {
	MaxBalance  int64 // the most a wallet may hold
	MaxTopUp    int64 // the most a single top-up may add
	MaxTransfer int64 // the most a single transfer may move
}

// DefaultLimits: Rp 20,000,000 per wallet, Rp 10,000,000 per top-up or transfer.
var DefaultLimits = Limits{MaxBalance: 20_000_000, MaxTopUp: 10_000_000, MaxTransfer: 10_000_000}

// Service holds the database pool and the rules.
type Service struct {
	pool   *pgxpool.Pool
	limits Limits
	log    *slog.Logger
	bankID int64 // the system account that funds top-ups
}

// New checks the limits, finds the bank account, and returns a ready Service.
func New(ctx context.Context, pool *pgxpool.Pool, limits Limits, log *slog.Logger) (*Service, error) {
	if limits.MaxBalance <= 0 || limits.MaxTopUp <= 0 || limits.MaxTransfer <= 0 ||
		limits.MaxTopUp > limits.MaxBalance || limits.MaxTransfer > limits.MaxBalance {
		return nil, fmt.Errorf("limits must be positive and no larger than the balance limit: %+v", limits)
	}
	s := &Service{pool: pool, limits: limits, log: log}
	err := pool.QueryRow(ctx, "SELECT id FROM accounts WHERE code = 'bank'").Scan(&s.bankID)
	if err != nil {
		return nil, fmt.Errorf("finding the bank account (are the migrations applied?): %w", err)
	}
	return s, nil
}

// Wallet is a user's wallet. Balance is whole rupiah.
type Wallet struct {
	ID        int64     `json:"id"`
	Name      string    `json:"name"`
	Balance   int64     `json:"balance"`
	CreatedAt time.Time `json:"created_at"`
}

// CreateWallet opens an empty wallet for name.
func (s *Service) CreateWallet(ctx context.Context, name string) (Wallet, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return Wallet{}, &InputError{"name must not be blank"}
	}
	if utf8.RuneCountInString(name) > 100 {
		return Wallet{}, &InputError{"name must be at most 100 characters"}
	}
	if hasControlChars(name) {
		return Wallet{}, &InputError{"name must not contain control characters such as line breaks"}
	}
	w := Wallet{Name: name}
	err := s.pool.QueryRow(ctx,
		`INSERT INTO accounts (kind, name, balance) VALUES ('user', $1, 0)
		 RETURNING id, balance, created_at`, name).Scan(&w.ID, &w.Balance, &w.CreatedAt)
	return w, err
}

// hasControlChars catches invisible characters (line breaks, tabs, NUL) that
// have no business in a name or note and can break logs and notifications.
func hasControlChars(s string) bool {
	for _, r := range s {
		if unicode.IsControl(r) {
			return true
		}
	}
	return false
}

// GetWallet returns a user wallet. System accounts are not wallets: asking for
// the bank account is a 404 like any other missing wallet.
func (s *Service) GetWallet(ctx context.Context, id int64) (Wallet, error) {
	w := Wallet{ID: id}
	err := s.pool.QueryRow(ctx,
		`SELECT name, balance, created_at FROM accounts WHERE id = $1 AND kind = 'user'`, id).
		Scan(&w.Name, &w.Balance, &w.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Wallet{}, fmt.Errorf("wallet %d: %w", id, ErrNotFound)
	}
	return w, err
}

// TopUpResult is what a top-up returns.
type TopUpResult struct {
	TransactionID int64 `json:"transaction_id"`
	WalletID      int64 `json:"wallet_id"`
	Amount        int64 `json:"amount"`
	Balance       int64 `json:"balance"`
}

// TopUp adds money to a wallet from the bank account, as one transaction with
// two entries: +amount on the wallet, -amount on the bank. key is optional; with
// one, a repeated request gets the first answer back (replayed=true).
func (s *Service) TopUp(ctx context.Context, walletID, amount int64, key string) (res TopUpResult, replayed bool, err error) {
	if amount <= 0 {
		return res, false, &InputError{"amount must be a whole number of rupiah, at least 1"}
	}
	if amount > s.limits.MaxTopUp {
		return res, false, &RuleError{fmt.Sprintf("a single top-up can be at most Rp %d", s.limits.MaxTopUp)}
	}
	if key != "" {
		if err := checkKey(key); err != nil {
			return res, false, err
		}
	}
	hash := requestHash("topup", walletID, amount)

	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if key != "" {
			saved, err := claimKey(ctx, tx, "topup", key, hash)
			if err != nil {
				return err
			}
			if saved != nil {
				replayed = true
				return json.Unmarshal(saved, &res)
			}
		}
		res = TopUpResult{WalletID: walletID, Amount: amount}

		// FOR UPDATE locks the wallet row until this transaction ends. Two top-ups
		// on the same wallet take turns, so the second one sees the first one's
		// balance before checking the limit.
		var balance int64
		err := tx.QueryRow(ctx,
			`SELECT balance FROM accounts WHERE id = $1 AND kind = 'user' FOR UPDATE`, walletID).Scan(&balance)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("wallet %d: %w", walletID, ErrNotFound)
		}
		if err != nil {
			return err
		}
		// Written as a subtraction so it can't overflow int64.
		if balance > s.limits.MaxBalance-amount {
			return &RuleError{fmt.Sprintf(
				"this top-up would take the balance to Rp %d; a wallet can hold at most Rp %d",
				balance+amount, s.limits.MaxBalance)}
		}

		if err := tx.QueryRow(ctx,
			`INSERT INTO transactions (kind) VALUES ('topup') RETURNING id`).Scan(&res.TransactionID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO entries (transaction_id, account_id, amount) VALUES ($1, $2, $3), ($1, $4, $5)`,
			res.TransactionID, walletID, amount, s.bankID, -amount); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx,
			`UPDATE accounts SET balance = balance + $1 WHERE id = $2 RETURNING balance`,
			amount, walletID).Scan(&res.Balance); err != nil {
			return err
		}
		if err := enqueue(ctx, tx, walletID, res.TransactionID, "topup.received",
			map[string]any{"amount": amount, "balance": res.Balance}); err != nil {
			return err
		}
		if key != "" {
			return saveKey(ctx, tx, "topup", key, res.TransactionID, res)
		}
		return nil
	})
	return res, replayed, err
}

// Entry is one line of a wallet's history.
// For a transfer, CounterpartyWalletID is the other wallet (null for top-ups,
// whose other side is the bank).
type Entry struct {
	ID                   int64     `json:"id"`
	TransactionID        int64     `json:"transaction_id"`
	Kind                 string    `json:"kind"`
	Amount               int64     `json:"amount"`
	Note                 *string   `json:"note"`
	CounterpartyWalletID *int64    `json:"counterparty_wallet_id"`
	CreatedAt            time.Time `json:"created_at"`
}

// Entries returns a wallet's newest entries first, at most limit of them.
func (s *Service) Entries(ctx context.Context, walletID int64, limit int) ([]Entry, error) {
	if limit < 1 || limit > 500 {
		return nil, &InputError{"limit must be between 1 and 500"}
	}
	var out []Entry
	// One snapshot for both queries, so the wallet check and the list agree.
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly},
		func(tx pgx.Tx) error {
			var exists bool
			if err := tx.QueryRow(ctx,
				`SELECT EXISTS (SELECT 1 FROM accounts WHERE id = $1 AND kind = 'user')`, walletID).Scan(&exists); err != nil {
				return err
			}
			if !exists {
				return fmt.Errorf("wallet %d: %w", walletID, ErrNotFound)
			}
			rows, err := tx.Query(ctx,
				`SELECT e.id, e.transaction_id, t.kind, e.amount, t.note, other.account_id, e.created_at
				 FROM entries e
				 JOIN transactions t ON t.id = e.transaction_id
				 LEFT JOIN LATERAL (
				     SELECT o.account_id FROM entries o JOIN accounts a ON a.id = o.account_id
				     WHERE o.transaction_id = e.transaction_id AND o.id <> e.id AND a.kind = 'user'
				     LIMIT 1
				 ) other ON true
				 WHERE e.account_id = $1 ORDER BY e.id DESC LIMIT $2`, walletID, limit)
			if err != nil {
				return err
			}
			out, err = pgx.CollectRows(rows, pgx.RowToStructByPos[Entry])
			return err
		})
	if out == nil && err == nil {
		out = []Entry{}
	}
	return out, err
}
