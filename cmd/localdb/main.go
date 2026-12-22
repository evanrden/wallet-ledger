// Command localdb starts a private PostgreSQL 18 for trying the API on your own
// machine, without installing PostgreSQL or Docker. It downloads PostgreSQL the
// first time, keeps its data in .pg-local/ (ignored by git), and stops on Ctrl+C.
//
//	go run ./cmd/localdb             # listens on port 5433
//	DATABASE_URL=postgres://postgres:postgres@localhost:5433/wallet?sslmode=disable go run ./cmd/server
package main

import (
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
)

func main() {
	const port = 5433
	dir, err := filepath.Abs(".pg-local")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	pg := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().
		Version(embeddedpostgres.V18).
		Port(port).
		Database("wallet").
		Encoding("UTF8").
		Locale("C").
		DataPath(filepath.Join(dir, "data")).
		RuntimePath(filepath.Join(dir, "runtime")).
		BinariesPath(filepath.Join(dir, "bin")).
		StartTimeout(90 * time.Second))
	if err := pg.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "starting PostgreSQL:", err)
		os.Exit(1)
	}
	fmt.Printf("PostgreSQL is running on port %d. DATABASE_URL=postgres://postgres:postgres@localhost:%d/wallet?sslmode=disable\n", port, port)
	fmt.Println("Press Ctrl+C to stop it.")

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	if err := pg.Stop(); err != nil {
		fmt.Fprintln(os.Stderr, "stopping PostgreSQL:", err)
		os.Exit(1)
	}
	fmt.Println("stopped")
}
