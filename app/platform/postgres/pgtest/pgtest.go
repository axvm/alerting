// Package pgtest gives tests a real, empty, migrated Postgres database.
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"alertengine/app/platform/postgres"
)

// Open returns a pool on a fresh database with every migration applied. The
// database is dropped when the test ends. The server comes from
// TEST_DATABASE_URL; without it the test is skipped.
func Open(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := OpenEmpty(t)
	if _, err := postgres.Migrate(context.Background(), pool); err != nil {
		t.Fatalf("pgtest: migrate: %v", err)
	}
	return pool
}

// OpenEmpty is Open without the migrations: a database with nothing in it.
func OpenEmpty(t *testing.T) *pgxpool.Pool {
	t.Helper()
	server := os.Getenv("TEST_DATABASE_URL")
	if server == "" {
		t.Skip("TEST_DATABASE_URL is not set: skipping a test that needs Postgres")
	}
	ctx := context.Background()

	suffix := make([]byte, 6)
	if _, err := rand.Read(suffix); err != nil {
		t.Fatal(err)
	}
	name := "test_" + hex.EncodeToString(suffix)

	admin, err := pgx.Connect(ctx, server)
	if err != nil {
		t.Fatalf("pgtest: connect: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("pgtest: create database: %v", err)
	}

	target, err := url.Parse(server)
	if err != nil {
		t.Fatalf("pgtest: TEST_DATABASE_URL: %v", err)
	}
	target.Path = "/" + name
	pool, err := postgres.Connect(ctx, target.String())
	if err != nil {
		t.Fatalf("pgtest: connect to the new database: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, _ = admin.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
		_ = admin.Close(ctx)
	})
	return pool
}
