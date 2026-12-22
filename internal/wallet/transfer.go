package wallet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

// TransferRequest is one wallet paying another.
type TransferRequest struct {
	From   int64
	To     int64
	Amount int64
	Note   string
}

// TransferResult is what the sender gets back. It shows the sender's new balance
// only: the receiver's balance is none of the sender's business.
type TransferResult struct {
	TransactionID int64   `json:"transaction_id"`
	FromWalletID  int64   `json:"from_wallet_id"`
	ToWalletID    int64   `json:"to_wallet_id"`
	Amount        int64   `json:"amount"`
	Note          *string `json:"note"`
	Balance       int64   `json:"balance"`
}

// Transfer moves money from one wallet to another as one transaction with two
// entries: -amount on the sender, +amount on the receiver. key is required:
// a repeated request with the same key gets the first answer back (replayed=true)
// and pays nothing.
func (s *Service) Transfer(ctx context.Context, req TransferRequest, key string) (res TransferResult, replayed bool, err error) {
	req.Note = strings.TrimSpace(req.Note)
	switch {
	case key == "":
		return res, false, &InputError{"transfers need an Idempotency-Key header, so a repeated request can't pay twice"}
	case req.From < 1 || req.To < 1:
		return res, false, &InputError{"from_wallet_id and to_wallet_id must be positive whole numbers"}
	case req.From == req.To:
		return res, false, &InputError{"a wallet can't send money to itself"}
	case req.Amount <= 0:
		return res, false, &InputError{"amount must be a whole number of rupiah, at least 1"}
	case utf8.RuneCountInString(req.Note) > 140:
		return res, false, &InputError{"note must be at most 140 characters"}
	case hasControlChars(req.Note):
		return res, false, &InputError{"note must not contain control characters such as line breaks"}
	case req.Amount > s.limits.MaxTransfer:
		return res, false, &RuleError{fmt.Sprintf("a single transfer can be at most Rp %d", s.limits.MaxTransfer)}
	}
	if err := checkKey(key); err != nil {
		return res, false, err
	}
	hash := requestHash("transfer", req.From, req.To, req.Amount, req.Note)

	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		saved, err := claimKey(ctx, tx, "transfer", key, hash)
		if err != nil {
			return err
		}
		if saved != nil {
			replayed = true
			return json.Unmarshal(saved, &res)
		}

		// Lock both wallets, LOWEST ID FIRST, whichever way the money goes.
		// If A->B locked A then B while B->A locked B then A, each could end up
		// holding one wallet and waiting for the other forever (a deadlock).
		// With one fixed order, the second transfer simply waits its turn.
		first, second := req.From, req.To
		if first > second {
			first, second = second, first
		}
		balances := map[int64]int64{}
		for _, id := range []int64{first, second} {
			var balance int64
			err := tx.QueryRow(ctx,
				`SELECT balance FROM accounts WHERE id = $1 AND kind = 'user' FOR UPDATE`, id).Scan(&balance)
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("wallet %d: %w", id, ErrNotFound)
			}
			if err != nil {
				return err
			}
			balances[id] = balance
		}

		if balances[req.From] < req.Amount {
			return &RuleError{fmt.Sprintf("wallet %d has Rp %d, not enough to send Rp %d",
				req.From, balances[req.From], req.Amount)}
		}
		// Written as a subtraction so it can't overflow. The message doesn't
		// reveal the receiver's balance.
		if balances[req.To] > s.limits.MaxBalance-req.Amount {
			return &RuleError{fmt.Sprintf("the receiving wallet can't take this amount right now; a wallet can hold at most Rp %d",
				s.limits.MaxBalance)}
		}

		res = TransferResult{FromWalletID: req.From, ToWalletID: req.To, Amount: req.Amount}
		if req.Note != "" {
			res.Note = &req.Note
		}
		if err := tx.QueryRow(ctx,
			`INSERT INTO transactions (kind, note) VALUES ('transfer', $1) RETURNING id`,
			res.Note).Scan(&res.TransactionID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO entries (transaction_id, account_id, amount) VALUES ($1, $2, $3), ($1, $4, $5)`,
			res.TransactionID, req.From, -req.Amount, req.To, req.Amount); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx,
			`UPDATE accounts SET balance = balance - $1 WHERE id = $2 RETURNING balance`,
			req.Amount, req.From).Scan(&res.Balance); err != nil {
			return err
		}
		var toBalance int64
		if err := tx.QueryRow(ctx,
			`UPDATE accounts SET balance = balance + $1 WHERE id = $2 RETURNING balance`,
			req.Amount, req.To).Scan(&toBalance); err != nil {
			return err
		}
		// One notification for each side, each showing only that wallet's balance.
		if err := enqueue(ctx, tx, req.From, res.TransactionID, "transfer.sent", map[string]any{
			"amount": req.Amount, "to_wallet_id": req.To, "note": res.Note, "balance": res.Balance,
		}); err != nil {
			return err
		}
		if err := enqueue(ctx, tx, req.To, res.TransactionID, "transfer.received", map[string]any{
			"amount": req.Amount, "from_wallet_id": req.From, "note": res.Note, "balance": toBalance,
		}); err != nil {
			return err
		}
		return saveKey(ctx, tx, "transfer", key, res.TransactionID, res)
	})
	return res, replayed, err
}
