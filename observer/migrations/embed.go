// Package observermigrations embeds the observer database migrations.
//
// The observer schema has its own migration directory and its own goose
// version table (goose_observer_version), so a TaskMesh deploy and an observer
// deploy never share migration state (OBS-013a).
package observermigrations

import "embed"

// FS holds the goose migration files of the observer schema.
//
//go:embed *.sql
var FS embed.FS

// Dir is the directory inside FS holding the migrations.
const Dir = "."
