//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/taskmesh/taskmesh/internal/store/postgres"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
)

func TestConnectRejectsEmptyDSN(t *testing.T) {
	_, err := postgres.Connect(context.Background(), postgres.Config{})
	if err == nil {
		t.Fatal("empty DSN must be rejected")
	}
}

func TestConnectAndPing(t *testing.T) {
	dsn, err := testkit.DSN()
	if err != nil {
		t.Fatalf("testkit: %v", err)
	}
	if dsn == "" {
		t.Skip("unit-only mode requested")
	}

	pool, err := postgres.Connect(context.Background(), postgres.Config{
		DSN:             dsn,
		ConnectTimeout:  10 * time.Second,
		ApplicationName: "taskmesh-test",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer pool.Close()

	now, err := postgres.DBTime(context.Background(), pool)
	if err != nil {
		t.Fatalf("DBTime: %v", err)
	}
	if now.IsZero() {
		t.Fatal("db time must not be zero")
	}
}
