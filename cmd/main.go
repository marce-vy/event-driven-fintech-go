package main

import (
	"database/sql"
	"log"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/marce-vy/event-driven-fintech-go/internal/app"
	"github.com/marce-vy/event-driven-fintech-go/internal/config"
	"github.com/marce-vy/event-driven-fintech-go/internal/infra/db/pg"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	db, err := sql.Open("pgx", cfg.DBDSN)
	if err != nil {
		log.Fatalf("db open failed: %v", err)
	}

	executor := pg.NewSQLQueryExecutorFromDB(db)

	application := app.NewAppWithRepos(
		pg.NewPaymentsRepository(executor, db),
		pg.NewWalletRepository(executor, db),
		nil,
		app.WithCloseFn(db.Close),
		app.WithKafkaConfig(cfg.Kafka),
	)

	if err := application.Run(); err != nil {
		log.Fatalf("app error: %v", err)
	}
	log.Println("application exited successfully")
}
