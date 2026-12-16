// Package postgres holds the database schema, as migrations applied in order.
package postgres

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"log"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/tern/v2/migrate"
)

// Files are named NNN_description.sql and run in number order. Never edit one
// that has been applied anywhere: add a new file instead.
//
//go:embed migrations/*.sql
var migrations embed.FS

// versionTable records which migrations a database has had.
const versionTable = "public.schema_version"

// Migrate brings the database schema up to date. It's safe to call from
// several processes at once: tern takes a Postgres advisory lock, so one
// applies the migrations and the others wait, then find nothing to do.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	// tern works on a single connection, and the lock belongs to it.
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()

	m, err := migrate.NewMigrator(ctx, conn.Conn(), versionTable)
	if err != nil {
		return fmt.Errorf("create migrator: %w", err)
	}
	files, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return err
	}
	if err := m.LoadMigrations(files); err != nil {
		return fmt.Errorf("load migrations: %w", err)
	}
	m.OnStart = func(seq int32, name, _, _ string) {
		log.Printf("applying migration %d: %s", seq, name)
	}
	return m.Migrate(ctx)
}
