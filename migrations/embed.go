// Package migrations embeds the TaskMesh database migrations.
//
// The migration files are owned by the persistence task; embedding them keeps
// the production schema and the test schema in sync.
package migrations

import "embed"

// FS holds the goose migration files of the baseline schema.
//
//go:embed *.sql
var FS embed.FS

// Dir is the directory inside FS holding the migrations.
const Dir = "."
