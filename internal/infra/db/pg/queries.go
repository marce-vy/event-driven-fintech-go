package pg

import "fmt"

const (
	InsertPaymentSQL = `
		INSERT INTO payments (
			payment_id, user_id, wallet_id, service_id,
			amount, currency, status, gateway_status,
			gateway_charge_id, failure_reason, retry_count
		) VALUES (
			$1, $2, $3, $4,
			$5, $6, $7, $8,
			$9, $10, $11
		)`

	GetPaymentByIDSQL = `
		SELECT
			payment_id, user_id, wallet_id, service_id,
			amount, currency, status, gateway_status,
			gateway_charge_id, failure_reason, retry_count,
			created_at, updated_at
		FROM payments
		WHERE payment_id = $1
	`

	UpdatePaymentSQL = `
		UPDATE payments
		SET
			status = $2,
			gateway_status = $3,
			gateway_charge_id = $4,
			failure_reason = $5,
			retry_count = $6,
			updated_at = now()
		WHERE payment_id = $1
	`

	GetWalletForUpdateSQL = `
		SELECT wallet_id, user_id, currency, balance, status, created_at, updated_at
		FROM wallets
		WHERE wallet_id = $1
		FOR UPDATE
	`

	UpdateWalletBalanceSQL = `
		UPDATE wallets
		SET balance = $2, updated_at = now()
		WHERE wallet_id = $1
	`

	InsertWalletMovementSQL = `
		INSERT INTO wallet_movements (
			movement_id, wallet_id, type, amount, reason, reference_type, reference_id, idempotency_key
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8
		)
		ON CONFLICT (wallet_id, idempotency_key) DO NOTHING
	`
)

var (
	PaymentOutboxInsertSQL,
	PaymentOutboxGetByIDSQL,
	PaymentOutboxListPendingOrRetryableSQL = buildOutboxQueries("payment_outbox_events")

	WalletOutboxInsertSQL,
	WalletOutboxGetByIDSQL,
	WalletOutboxListPendingOrRetryableSQL = buildOutboxQueries("wallet_outbox_events")

	GatewayOutboxInsertSQL,
	GatewayOutboxGetByIDSQL,
	GatewayOutboxListPendingOrRetryableSQL = buildOutboxQueries("gateway_outbox_events")
)

func buildOutboxQueries(table string) (insertSQL, getByIDSQL, listPendingOrRetryableSQL string) {
	insertSQL = fmt.Sprintf(`
		INSERT INTO %s (
			event_id, aggregate_type, aggregate_id, event_type,
			payload, lifecycle_state, last_attempted_at, last_outcome_at,
			last_outcome_detail
		) VALUES (
			$1, $2, $3, $4,
			$5, $6, $7, $8,
			$9
		)`, table)

	getByIDSQL = fmt.Sprintf(`
		SELECT
			event_id, aggregate_type, aggregate_id, event_type,
			payload, lifecycle_state, last_attempted_at, last_outcome_at,
			last_outcome_detail, created_at, updated_at
		FROM %s
		WHERE event_id = $1
	`, table)

	listPendingOrRetryableSQL = fmt.Sprintf(`
		SELECT
			event_id, aggregate_type, aggregate_id, event_type,
			payload, lifecycle_state, last_attempted_at, last_outcome_at,
			last_outcome_detail, created_at, updated_at
		FROM %s
		WHERE lifecycle_state IN ($1, $2)
		ORDER BY created_at ASC
		LIMIT $3
	`, table)

	return insertSQL, getByIDSQL, listPendingOrRetryableSQL
}
