// Package db opens the PostgreSQL connection pool and applies migrations.
package db

import (
	"context"
	"fmt"
	"io/fs"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/evanrden/wallet-ledger/migrations"
)

// Open creates a connection pool. Every connection gives up on a row lock after
// 5 seconds instead of waiting forever; the API turns that into a 503 "try again".
func Open(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("database url: %w", err)
	}
	if !strings.Contains(url, "pool_max_conns") {
		cfg.MaxConns = 10
	}
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "5s"
	// Always talk UTF-8. Left to the server, a WIN1252 database also picks
	// WIN1252 here, and text is then stored as unconverted bytes.
	cfg.ConnConfig.RuntimeParams["client_encoding"] = "UTF8"
	cfg.ConnConfig.RuntimeParams["application_name"] = "wallet-ledger"
	return pgxpool.NewWithConfig(ctx, cfg)
}

// CheckUTF8 refuses a database that isn't UTF-8. Names and notes can hold any
// language or emoji. On Windows, initdb defaults to WIN1252; there, a 40-character
// Chinese name counts as 120 characters against the 100-character limit (a 500
// error), and text functions like upper() give wrong answers. Stop at start-up
// with a clear message instead.
func CheckUTF8(ctx context.Context, pool *pgxpool.Pool) error {
	var enc string
	if err := pool.QueryRow(ctx, "SHOW server_encoding").Scan(&enc); err != nil {
		return err
	}
	if enc != "UTF8" {
		return fmt.Errorf("the database uses %s encoding; create it with ENCODING 'UTF8'", enc)
	}
	return nil
}

// migrationLock is the key of the PostgreSQL advisory lock that makes two
// servers starting at the same time apply the migrations one after the other.
const migrationLock = 721_001

// Migrate applies the SQL files in migrations/ that haven't been applied yet, in
// name order, each in its own transaction, and returns the names it applied.
func Migrate(ctx context.Context, pool *pgxpool.Pool) ([]string, error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()

	// The pool's 5 s lock_timeout also applies to advisory locks. A second server
	// waiting for the first one's migrations must wait as long as that takes.
	if _, err := conn.Exec(ctx, "SET lock_timeout = 0"); err != nil {
		return nil, err
	}
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", migrationLock); err != nil {
		return nil, err
	}
	defer func() {
		// Background context: release the lock even if ctx was cancelled.
		_, _ = conn.Exec(context.Background(), "SELECT pg_advisory_unlock($1)", migrationLock)
		_, _ = conn.Exec(context.Background(), "RESET lock_timeout")
	}()
	// Back to 5 s for the migrations themselves, so DDL gives up behind live traffic.
	if _, err := conn.Exec(ctx, "RESET lock_timeout"); err != nil {
		return nil, err
	}

	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		name       text PRIMARY KEY,
		applied_at timestamptz NOT NULL DEFAULT now()
	)`); err != nil {
		return nil, err
	}

	names, err := fs.Glob(migrations.Files, "*.sql")
	if err != nil {
		return nil, err
	}
	sort.Strings(names)

	var applied []string
	for _, name := range names {
		var done bool
		if err := conn.QueryRow(ctx,
			"SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE name = $1)", name).Scan(&done); err != nil {
			return applied, err
		}
		if done {
			continue
		}
		sql, err := migrations.Files.ReadFile(name)
		if err != nil {
			return applied, err
		}
		err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, string(sql)); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, "INSERT INTO schema_migrations (name) VALUES ($1)", name)
			return err
		})
		if err != nil {
			return applied, fmt.Errorf("migration %s: %w", name, err)
		}
		applied = append(applied, name)
	}
	return applied, nil
}
