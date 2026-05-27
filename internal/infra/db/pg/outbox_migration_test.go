package pg

import (
	"fmt"
	"testing"
)

func TestOutboxMigrationFilesExist(t *testing.T) {
	t.Parallel()

	for _, suffix := range []string{".up.sql", ".down.sql"} {
		name := outboxMigrationBaseName + suffix
		if got := readMigrationFile(t, name); got == "" {
			t.Fatalf("expected migration %s to be non-empty", name)
		}
	}
}

func TestOutboxUpMigrationCreatesExpectedTables(t *testing.T) {
	t.Parallel()

	upSQL := readMigrationFile(t, outboxMigrationBaseName+".up.sql")

	for _, table := range []string{
		"payment_outbox_events",
		"wallet_outbox_events",
		"gateway_outbox_events",
	} {
		t.Run(table, func(t *testing.T) {
			requireSQLContains(t, upSQL, fmt.Sprintf("create table %s (", table))
			requireSQLContains(t, upSQL, "event_id text primary key")
			requireSQLContains(t, upSQL, "aggregate_type text not null")
			requireSQLContains(t, upSQL, "aggregate_id text not null")
			requireSQLContains(t, upSQL, "event_type text not null")
			requireSQLContains(t, upSQL, "payload jsonb not null")
			requireSQLContains(t, upSQL, "lifecycle_state text not null")
			requireSQLContains(t, upSQL, "last_attempted_at timestamptz")
			requireSQLContains(t, upSQL, "last_outcome_at timestamptz")
			requireSQLContains(t, upSQL, "last_outcome_detail text")
			requireSQLContains(t, upSQL, "created_at timestamptz not null default now()")
			requireSQLContains(t, upSQL, "updated_at timestamptz not null default now()")
		})
	}
}

func TestOutboxUpMigrationAddsLifecycleConstraintsAndDiscoveryIndexes(t *testing.T) {
	t.Parallel()

	upSQL := readMigrationFile(t, outboxMigrationBaseName+".up.sql")

	for _, table := range []string{
		"payment_outbox_events",
		"wallet_outbox_events",
		"gateway_outbox_events",
	} {
		t.Run(table, func(t *testing.T) {
			requireSQLContains(t, upSQL, fmt.Sprintf(
				"constraint %s_lifecycle_state_check check (lifecycle_state in ('pending', 'published', 'failed', 'retryable'))",
				table,
			))
			requireSQLContains(t, upSQL, fmt.Sprintf(
				"create index idx_%s_state_created_at on %s (lifecycle_state, created_at)",
				table, table,
			))
			requireSQLContains(t, upSQL, fmt.Sprintf(
				"create index idx_%s_aggregate on %s (aggregate_type, aggregate_id)",
				table, table,
			))
		})
	}
}

func TestOutboxDownMigrationDropsOutboxTables(t *testing.T) {
	t.Parallel()

	downSQL := readMigrationFile(t, outboxMigrationBaseName+".down.sql")

	for _, table := range []string{
		"payment_outbox_events",
		"wallet_outbox_events",
		"gateway_outbox_events",
	} {
		requireSQLContains(t, downSQL, fmt.Sprintf("drop table if exists %s", table))
	}
}
