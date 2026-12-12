package store

import (
	"context"
	"crypto/cipher"
	"errors"
	"fmt"
	"sort"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ratneshsingh-dul/AgentCircuit/migrations"
)

type Store struct {
	pool        *pgxpool.Pool
	guardCipher cipher.AEAD
}

func Open(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() { s.pool.Close() }

func migrationNames() ([]string, error) {
	entries, err := migrations.Files.ReadDir(".")
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	sort.Strings(names)
	return names, nil
}

func (s *Store) Migrate(ctx context.Context, serviceRole string) error {
	if serviceRole == "" {
		return errors.New("migration requires a separate service role")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(663627402152408458)"); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	var eligible bool
	err = tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM pg_roles WHERE rolname=$1 AND rolname<>current_user
		AND rolcanlogin AND NOT rolsuper AND NOT rolbypassrls AND NOT rolcreaterole
	)`, serviceRole).Scan(&eligible)
	if err != nil {
		return err
	}
	if !eligible {
		return errors.New("service role must already exist and be an unprivileged login")
	}
	names, err := migrationNames()
	if err != nil {
		return err
	}
	for _, name := range names {
		var applied bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE name=$1)", name).Scan(&applied); err != nil {
			return err
		}
		if applied {
			continue
		}
		sql, err := migrations.Files.ReadFile(name)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, string(sql), pgx.QueryExecModeSimpleProtocol); err != nil {
			return fmt.Errorf("apply migration %s: %w", name, err)
		}
		if _, err = tx.Exec(ctx, "INSERT INTO schema_migrations(name) VALUES($1)", name); err != nil {
			return err
		}
	}
	role := pgx.Identifier{serviceRole}.Sanitize()
	grants := []string{
		"GRANT USAGE ON SCHEMA public TO " + role,
		"GRANT SELECT ON schema_migrations, tenants TO " + role,
		"GRANT SELECT, INSERT ON events, checkpoints, session_create_idempotency TO " + role,
		"GRANT SELECT, INSERT, UPDATE ON sessions, effects, jobs, approvals, idempotency_keys, budget_reservations TO " + role,
		"GRANT SELECT, INSERT ON grant_redemptions TO " + role,
	}
	for _, grant := range grants {
		if _, err := tx.Exec(ctx, grant); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (s *Store) Ready(ctx context.Context) error {
	names, err := migrationNames()
	if err != nil {
		return err
	}
	var count int
	var roleSafe bool
	err = s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM schema_migrations WHERE name=ANY($1)),
		NOT (rolsuper OR rolbypassrls OR rolcreaterole)
		AND NOT EXISTS (
			SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
			WHERE n.nspname='public' AND c.relname IN ('sessions','events','checkpoints')
			AND pg_has_role(c.relowner, 'USAGE')
		) FROM pg_roles WHERE rolname=current_user`, names).Scan(&count, &roleSafe)
	if err != nil {
		return err
	}
	if count != len(names) || !roleSafe {
		return errors.New("gateway requires current migrations and an unprivileged service role")
	}
	return nil
}

func (s *Store) tenantTx(ctx context.Context, tenant string) (pgx.Tx, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, "SELECT set_config('agentcircuit.tenant_id', $1, true)", tenant); err != nil {
		_ = tx.Rollback(context.Background())
		return nil, err
	}
	return tx, nil
}

func (s *Store) SeedTenant(ctx context.Context, tenant string) error {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(ctx, "INSERT INTO tenants(id) VALUES($1) ON CONFLICT DO NOTHING", tenant); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
