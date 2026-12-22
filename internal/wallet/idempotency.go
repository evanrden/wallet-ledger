package wallet

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5"
)

// Keys are 8 to 100 visible ASCII characters; a UUID is typical.
var keyPattern = regexp.MustCompile(`^[\x21-\x7E]{8,100}$`)

func checkKey(key string) error {
	if !keyPattern.MatchString(key) {
		return &InputError{"Idempotency-Key must be 8 to 100 visible ASCII characters, for example a UUID"}
	}
	return nil
}

// requestHash fingerprints a request, so a key reused for a different request
// can be told apart from a genuine retry.
func requestHash(parts ...any) string {
	strs := make([]string, len(parts))
	for i, p := range parts {
		strs[i] = fmt.Sprint(p)
	}
	sum := sha256.Sum256([]byte(strings.Join(strs, "\x00")))
	return hex.EncodeToString(sum[:])
}

// claimKey claims an idempotency key inside the payment's transaction.
//
// It returns nil when the key is new: go ahead with the payment. It returns the
// saved response when the key was already used for this same request: answer
// with that instead of paying again.
//
// If another request holding the same key is still running, PostgreSQL makes this
// INSERT wait until that one commits (then this is a replay) or rolls back (then
// the key is free and this request goes ahead).
func claimKey(ctx context.Context, tx pgx.Tx, scope, key, hash string) (json.RawMessage, error) {
	tag, err := tx.Exec(ctx,
		`INSERT INTO idempotency_keys (scope, key, request_hash) VALUES ($1, $2, $3)
		 ON CONFLICT (scope, key) DO NOTHING`, scope, key, hash)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 1 {
		return nil, nil
	}
	var savedHash string
	var response json.RawMessage
	if err := tx.QueryRow(ctx,
		`SELECT request_hash, response FROM idempotency_keys WHERE scope = $1 AND key = $2`,
		scope, key).Scan(&savedHash, &response); err != nil {
		return nil, err
	}
	if savedHash != hash {
		return nil, &RuleError{"this Idempotency-Key was already used for a different request; use a new key for a new payment"}
	}
	return response, nil
}

// saveKey stores the answer under the key, in the same transaction as the payment.
func saveKey(ctx context.Context, tx pgx.Tx, scope, key string, transactionID int64, response any) error {
	body, err := json.Marshal(response)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`UPDATE idempotency_keys SET transaction_id = $3, response = $4 WHERE scope = $1 AND key = $2`,
		scope, key, transactionID, body)
	return err
}
