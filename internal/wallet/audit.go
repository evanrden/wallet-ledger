package wallet

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// AuditReport says whether all the money adds up. Problems lists what doesn't.
type AuditReport struct {
	OK       bool     `json:"ok"`
	Problems []string `json:"problems"`
}

// Audit checks the whole ledger in one consistent snapshot of the database.
func (s *Service) Audit(ctx context.Context) (AuditReport, error) {
	var report AuditReport
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly},
		func(tx pgx.Tx) error {
			var err error
			report, err = auditWith(ctx, tx)
			return err
		})
	return report, err
}

// querier is anything that can run queries: the pool or an open transaction.
// Tests pass a transaction so the audit sees their deliberately broken,
// never-committed data.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func auditWith(ctx context.Context, q querier) (AuditReport, error) {
	report := AuditReport{Problems: []string{}}

	// 1. Money only moves, so every entry ever written adds up to zero.
	var total string
	if err := q.QueryRow(ctx, `SELECT coalesce(sum(amount), 0)::text FROM entries`).Scan(&total); err != nil {
		return report, err
	}
	if total != "0" {
		report.Problems = append(report.Problems, fmt.Sprintf("all entries add up to %s, not 0", total))
	}

	// 2. Each transaction adds up to zero and has at least two entries.
	rows, err := q.Query(ctx, `
		SELECT t.id, coalesce(sum(e.amount), 0)::text, count(e.id)
		FROM transactions t LEFT JOIN entries e ON e.transaction_id = t.id
		GROUP BY t.id
		HAVING coalesce(sum(e.amount), 0) <> 0 OR count(e.id) < 2
		ORDER BY t.id LIMIT 20`)
	if err != nil {
		return report, err
	}
	var id, lines int64
	var sum string
	_, err = pgx.ForEachRow(rows, []any{&id, &sum, &lines}, func() error {
		report.Problems = append(report.Problems,
			fmt.Sprintf("transaction %d: entries add up to %s over %d line(s)", id, sum, lines))
		return nil
	})
	if err != nil {
		return report, err
	}

	// 3. Each wallet's cached balance equals the sum of its entries.
	rows, err = q.Query(ctx, `
		SELECT a.id, a.balance, coalesce(sum(e.amount), 0)::text
		FROM accounts a LEFT JOIN entries e ON e.account_id = a.id
		WHERE a.kind = 'user'
		GROUP BY a.id
		HAVING a.balance <> coalesce(sum(e.amount), 0)
		ORDER BY a.id LIMIT 20`)
	if err != nil {
		return report, err
	}
	var balance int64
	_, err = pgx.ForEachRow(rows, []any{&id, &balance, &sum}, func() error {
		report.Problems = append(report.Problems,
			fmt.Sprintf("wallet %d: balance says %d but its entries add up to %s", id, balance, sum))
		return nil
	})
	if err != nil {
		return report, err
	}

	report.OK = len(report.Problems) == 0
	return report, nil
}
