package config

import "testing"

func TestLoadKafkaConfigDefaults(t *testing.T) {
	t.Setenv("DB_DSN", "postgres://user:pass@localhost:5432/db?sslmode=disable")
	t.Setenv("KAFKA_ENABLED", "")
	t.Setenv("KAFKA_BROKERS", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected config load success, got %v", err)
	}

	if cfg.Kafka.Enabled {
		t.Fatalf("expected kafka disabled by default")
	}
	if len(cfg.Kafka.Brokers) != 1 || cfg.Kafka.Brokers[0] != "localhost:9092" {
		t.Fatalf("expected default brokers [localhost:9092], got %v", cfg.Kafka.Brokers)
	}
	if cfg.Kafka.Topics.PaymentsCommands != "payments.commands" {
		t.Fatalf("unexpected default payments commands topic: %q", cfg.Kafka.Topics.PaymentsCommands)
	}
}
