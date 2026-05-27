SHELL := /bin/bash

ifneq (,$(wildcard .env))
include .env
export
endif

PG_SERVICE ?= postgresql@16
DB_USER ?= example_app_user
DB_PASS ?= change_me_local_only
DB_HOST ?= localhost
DB_PORT ?= 5432
DB_NAME ?= event_driven_payments
DB_SSLMODE ?= disable

export DB_USER DB_PASS DB_HOST DB_PORT DB_NAME DB_SSLMODE
export DB_DSN=postgres://$(DB_USER):$(DB_PASS)@$(DB_HOST):$(DB_PORT)/$(DB_NAME)?sslmode=$(DB_SSLMODE)

.PHONY: db-start db-stop db-user db-create migrate-up db-reset run

db-start:
	brew services start $(PG_SERVICE)

db-stop:
	brew services stop $(PG_SERVICE)

db-user:
	@createuser -s $(DB_USER) 2>/dev/null || true

db-create: db-user
	@createdb $(DB_NAME) -O $(DB_USER) 2>/dev/null || true

migrate-up:
	@test -n "$$DB_DSN" || (echo "DB_DSN is required" && exit 1)
	@for f in migrations/*up.sql; do \
		psql "$$DB_DSN" -f "$$f"; \
	done

db-reset:
	@dropdb --if-exists $(DB_NAME)
	@$(MAKE) db-create
	@$(MAKE) migrate-up

run: db-start db-create migrate-up
	go run ./cmd/main.go
