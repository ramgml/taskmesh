//go:build integration

package migrations_test

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

// observerRolesLockKey serializes test packages that create and drop the
// shared taskmesh_observer cluster roles on the same PostgreSQL instance.
const observerRolesLockKey int64 = 0x7461736b6d657368

func TestMain(m *testing.M) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	var conn *pgx.Conn
	if dsn != "" {
		ctx := context.Background()
		if c, err := pgx.Connect(ctx, dsn); err == nil {
			if _, err := c.Exec(ctx, "SELECT pg_advisory_lock($1)", observerRolesLockKey); err == nil {
				conn = c
			} else {
				_ = c.Close(ctx)
			}
		}
	}
	code := m.Run()
	if conn != nil {
		ctx := context.Background()
		_, _ = conn.Exec(ctx, "SELECT pg_advisory_unlock($1)", observerRolesLockKey)
		_ = conn.Close(ctx)
	}
	os.Exit(code)
}
