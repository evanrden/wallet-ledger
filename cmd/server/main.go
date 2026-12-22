// Command server runs the wallet API.
//
// Settings (environment variables):
//
//	DATABASE_URL  PostgreSQL connection string (required)
//	PORT          port to listen on (default 8080)
//	MAX_BALANCE   most a wallet may hold, in rupiah (default 20000000)
//	MAX_TOPUP     most a single top-up may add, in rupiah (default 10000000)
//	MAX_TRANSFER  most a single transfer may move, in rupiah (default 10000000)
//	NOTIFY_URL    where the worker POSTs payment notifications (optional; without
//	              it notifications wait in the outbox until a worker is configured)
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/evanrden/wallet-ledger/internal/db"
	"github.com/evanrden/wallet-ledger/internal/wallet"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(log); err != nil {
		log.Error("server stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	// Bad settings stop the server at start, not on the first request.
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		return errors.New("DATABASE_URL is not set")
	}
	port, err := envInt("PORT", 8080)
	if err != nil {
		return err
	}
	if port < 1 || port > 65535 {
		return fmt.Errorf("PORT must be between 1 and 65535, got %d", port)
	}
	limits := wallet.DefaultLimits
	if limits.MaxBalance, err = envInt("MAX_BALANCE", limits.MaxBalance); err != nil {
		return err
	}
	if limits.MaxTopUp, err = envInt("MAX_TOPUP", limits.MaxTopUp); err != nil {
		return err
	}
	if limits.MaxTransfer, err = envInt("MAX_TRANSFER", limits.MaxTransfer); err != nil {
		return err
	}

	// Ctrl+C or a SIGTERM from Docker cancels ctx and starts a clean shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := db.Open(ctx, dbURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	if err := db.CheckUTF8(ctx, pool); err != nil {
		return err
	}
	applied, err := db.Migrate(ctx, pool)
	if err != nil {
		return err
	}
	log.Info("migrations", "applied", applied)

	svc, err := wallet.New(ctx, pool, limits, log)
	if err != nil {
		return err
	}

	// The notification worker runs next to the API and stops with it.
	workerDone := make(chan struct{})
	if notifyURL := os.Getenv("NOTIFY_URL"); notifyURL != "" {
		cfg := wallet.DefaultNotifierConfig
		cfg.URL = notifyURL
		notifier, err := wallet.NewNotifier(pool, cfg, log)
		if err != nil {
			return err
		}
		go func() { notifier.Run(ctx); close(workerDone) }()
		log.Info("notification worker started", "url", notifyURL)
	} else {
		close(workerDone)
		log.Warn("NOTIFY_URL is not set: notifications are queued but not sent")
	}

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", port),
		Handler:           svc.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	serveErr := make(chan error, 1)
	go func() {
		log.Info("listening", "port", port)
		serveErr <- srv.ListenAndServe()
	}()

	select {
	case err := <-serveErr:
		// Couldn't serve (port taken, say): stop the worker cleanly before exiting.
		stop()
		<-workerDone
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	// Stop taking new requests and let the ones in progress finish (up to 10 s).
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = srv.Shutdown(shutdownCtx)
	// The worker finishes the deliveries it has started (each at most 5 s).
	<-workerDone
	log.Info("stopped cleanly")
	return err
}

func envInt(name string, def int64) (int64, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s must be a whole number, got %q", name, v)
	}
	return n, nil
}
