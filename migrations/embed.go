// Package migrations holds the SQL files that build the database, compiled
// into the program so the server can set up its own tables on start.
package migrations

import "embed"

//go:embed *.sql
var Files embed.FS
