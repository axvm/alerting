package postgres_test

import (
	"context"
	"sync"
	"testing"

	"alertengine/app/platform/postgres"
	"alertengine/app/platform/postgres/pgtest"
)

// Every pod migrates before it starts, so on a fresh cluster several do it
// at the same moment. Each migration must be applied exactly once and no
// caller may fail.
func TestMigrationsRunFromManyProcessesAtOnceAreAppliedOnce(t *testing.T) {
	pool := pgtest.OpenEmpty(t)
	ctx := context.Background()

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
