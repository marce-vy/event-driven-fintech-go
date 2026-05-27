package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	DBDSN string
	Kafka KafkaConfig
}

type KafkaConfig struct {
	Enabled bool

	Brokers      []string
	ClientID     string
	ProducerName string

	Topics KafkaTopics
	Groups KafkaGroups

	RequestTimeout time.Duration
	RetryBackoff   time.Duration
	MaxRetries     int
	PollTimeout    time.Duration
	CommitTimeout  time.Duration
}

type KafkaTopics struct {
	PaymentsCommands string
	PaymentsEvents   string
	WalletCommands   string
	WalletEvents     string
	GatewayCommands  string
	GatewayEvents    string
}

type KafkaGroups struct {
	PaymentsCommands      string
	WalletCommands        string
	PaymentsWalletEvents  string
	GatewayCommands       string
	PaymentsGatewayEvents string
}

func Load() (Config, error) {
	dsn := os.Getenv("DB_DSN")
	if dsn == "" {
		var missing []string
		user := os.Getenv("DB_USER")
		if user == "" {
			missing = append(missing, "DB_USER")
		}
		host := os.Getenv("DB_HOST")
		if host == "" {
			missing = append(missing, "DB_HOST")
		}
		port := os.Getenv("DB_PORT")
		if port == "" {
			missing = append(missing, "DB_PORT")
		}
		name := os.Getenv("DB_NAME")
		if name == "" {
			missing = append(missing, "DB_NAME")
		}
		sslmode := os.Getenv("DB_SSLMODE")
		if sslmode == "" {
			missing = append(missing, "DB_SSLMODE")
		}
		if len(missing) > 0 {
			return Config{}, fmt.Errorf("DB_DSN is required or set: %s", strings.Join(missing, ", "))
		}
		pass := os.Getenv("DB_PASS")
		dsn = fmt.Sprintf(
			"postgres://%s:%s@%s:%s/%s?sslmode=%s",
			user,
			pass,
			host,
			port,
			name,
			sslmode,
		)
	}

	cfg := Config{
		DBDSN: dsn,
		Kafka: loadKafkaConfig(),
	}
	return cfg, nil
}

func loadKafkaConfig() KafkaConfig {
	brokersRaw := getenv("KAFKA_BROKERS", "localhost:9092")
	brokers := splitCSV(brokersRaw)
	if len(brokers) == 0 {
		brokers = []string{"localhost:9092"}
	}

	return KafkaConfig{
		Enabled:        parseBool(os.Getenv("KAFKA_ENABLED")),
		Brokers:        brokers,
		ClientID:       getenv("KAFKA_CLIENT_ID", "event-driven-fintech-go"),
		ProducerName:   getenv("KAFKA_PRODUCER_NAME", "event-driven-fintech-go"),
		RequestTimeout: parseDuration("KAFKA_REQUEST_TIMEOUT", 10*time.Second),
		RetryBackoff:   parseDuration("KAFKA_RETRY_BACKOFF", 500*time.Millisecond),
		MaxRetries:     parseInt("KAFKA_MAX_RETRIES", 3),
		PollTimeout:    parseDuration("KAFKA_POLL_TIMEOUT", 2*time.Second),
		CommitTimeout:  parseDuration("KAFKA_COMMIT_TIMEOUT", 5*time.Second),
		Topics: KafkaTopics{
			PaymentsCommands: getenv("KAFKA_TOPIC_PAYMENTS_COMMANDS", "payments.commands"),
			PaymentsEvents:   getenv("KAFKA_TOPIC_PAYMENTS_EVENTS", "payments.events"),
			WalletCommands:   getenv("KAFKA_TOPIC_WALLET_COMMANDS", "wallet.commands"),
			WalletEvents:     getenv("KAFKA_TOPIC_WALLET_EVENTS", "wallet.events"),
			GatewayCommands:  getenv("KAFKA_TOPIC_GATEWAY_COMMANDS", "gateway.commands"),
			GatewayEvents:    getenv("KAFKA_TOPIC_GATEWAY_EVENTS", "gateway.events"),
		},
		Groups: KafkaGroups{
			PaymentsCommands:      getenv("KAFKA_GROUP_PAYMENTS_COMMANDS", "payments-cg"),
			WalletCommands:        getenv("KAFKA_GROUP_WALLET_COMMANDS", "wallet-cg"),
			PaymentsWalletEvents:  getenv("KAFKA_GROUP_PAYMENTS_WALLET_EVENTS", "payments-cg-wallet"),
			GatewayCommands:       getenv("KAFKA_GROUP_GATEWAY_COMMANDS", "gateway-cg"),
			PaymentsGatewayEvents: getenv("KAFKA_GROUP_PAYMENTS_GATEWAY_EVENTS", "payments-cg-events"),
		},
	}
}

func getenv(key, fallback string) string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	return v
}

func splitCSV(v string) []string {
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		item := strings.TrimSpace(p)
		if item != "" {
			out = append(out, item)
		}
	}
	return out
}

func parseDuration(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return fallback
	}
	return d
}

func parseInt(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return n
}

func parseBool(raw string) bool {
	raw = strings.TrimSpace(strings.ToLower(raw))
	switch raw {
	case "1", "true", "yes", "y", "on":
		return true
	default:
		return false
	}
}
