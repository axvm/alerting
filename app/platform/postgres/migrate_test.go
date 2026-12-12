package postgres_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"alertengine/app/platform/postgres"
	"alertengine/app/platform/postgres/pgtest"
)

// Every pod migrates before it starts, so on a fresh cluster several do it
// at the same moment. Each migration must be applied exactly once and no
// caller may fail.
func TestMigrationsRunFromManyProcessesAtOnceAreAppliedOnce(t *testing.T) {
	pool := pgtest.OpenEmpty(t)
	// If the callers ever block each other, fail in seconds, not after the
	// test binary's ten minutes.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Leave the pool two connections, fewer than there are callers: one
	// holds the lock while another waits for it. A migration that needed a
	// second connection while holding the lock would now wait for ever.
	for range pool.Config().MaxConns - 2 {
		held, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer held.Release()
	}

	var mu sync.Mutex
	applied := make(map[string]int)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			versions, err := postgres.Migrate(ctx, pool)
			if err != nil {
				t.Errorf("a concurrent migration failed: %v", err)
			}
			mu.Lock()
			defer mu.Unlock()
			for _, v := range versions {
				applied[v]++
			}
		})
	}
	wg.Wait()

	if len(applied) == 0 {
		t.Fatal("nothing was applied to an empty database")
	}
	for version, n := range applied {
		if n != 1 {
			t.Errorf("%s was applied %d times, want once", version, n)
		}
	}
	var recorded int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM schema_migrations`).Scan(&recorded); err != nil || recorded != len(applied) {
		t.Fatalf("%d migrations recorded, %d applied, err %v", recorded, len(applied), err)
	}

	// Running again changes nothing.
	again, err := postgres.Migrate(ctx, pool)
	if err != nil || len(again) != 0 {
		t.Fatalf("a second run applied %v, err %v; want nothing", again, err)
	}
	// The schema is usable: a table from the migrations exists.
	if _, err := pool.Exec(ctx, `SELECT 1 FROM rules LIMIT 1`); err != nil {
		t.Fatalf("the rules table is missing after migrating: %v", err)
	}
}
