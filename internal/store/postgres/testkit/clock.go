package testkit

import (
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// clockControl pins the database clock of a test schema.
//
// PostgreSQL resolves unqualified function calls through search_path, so a
// `now()` function defined in the test schema shadows pg_catalog.now() for
// every statement executed by the pool. The function returns the frozen
// instant while the clock is frozen and the real database time otherwise.
type clockControl struct {
	pool *pgxpool.Pool

	mu      sync.Mutex
	frozen  *time.Time
	initial *time.Time
}

func newClockControl(pool *pgxpool.Pool) *clockControl {
	return &clockControl{pool: pool}
}

// install creates the clock table and the shadowing now() function.
func (c *clockControl) install() error {
	ctx := ctxBackground()
	_, err := c.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS tm_test_clock (
			id integer PRIMARY KEY DEFAULT 1,
			frozen_at timestamptz
		);
		INSERT INTO tm_test_clock (id, frozen_at) VALUES (1, NULL)
		ON CONFLICT (id) DO NOTHING;
		CREATE OR REPLACE FUNCTION now() RETURNS timestamptz
			LANGUAGE sql STABLE AS $$
				SELECT COALESCE(
					(SELECT frozen_at FROM tm_test_clock WHERE id = 1),
					pg_catalog.now()
				)
			$$;
	`)
	if err != nil {
		return fmt.Errorf("testkit: install clock: %w", err)
	}
	return nil
}

// freeze pins the database clock to the given instant.
func (c *clockControl) freeze(at time.Time) {
	c.mu.Lock()
	frozen := at.UTC()
	c.frozen = &frozen
	c.mu.Unlock()

	if c.initial == nil {
		c.initial = &frozen
	}
	if err := c.write(frozen); err != nil {
		panic(fmt.Sprintf("testkit: freeze clock: %v", err))
	}
}

// advance moves the frozen clock forward.
func (c *clockControl) advance(delta time.Duration) {
	c.mu.Lock()
	if c.frozen == nil {
		c.mu.Unlock()
		panic("testkit: clock is not frozen, call FreezeTime first")
	}
	next := c.frozen.Add(delta)
	c.frozen = &next
	c.mu.Unlock()

	if err := c.write(next); err != nil {
		panic(fmt.Sprintf("testkit: advance clock: %v", err))
	}
}

func (c *clockControl) write(at time.Time) error {
	_, err := c.pool.Exec(ctxBackground(),
		"UPDATE tm_test_clock SET frozen_at = $1 WHERE id = 1", at)
	return err
}
