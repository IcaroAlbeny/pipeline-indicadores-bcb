# Makefile para Pipeline de Indicadores BCB
# Uso: make <target>

.PHONY: help up down logs restart test dbt-seed dbt-run dbt-test dbt-docs clean

# Variáveis
COMPOSE_FILE := docker-compose.yml
DBT_DIR := dbt

help: ## Mostra esta ajuda
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

# ============================================================
# Docker Compose
# ============================================================
up: ## Sobe todos os containers (Postgres, Airflow, dbt)
	docker compose -f $(COMPOSE_FILE) up -d --build

down: ## Para e remove containers
	docker compose -f $(COMPOSE_FILE) down

down-v: ## Para e remove containers + volumes (CUIDADO: apaga dados)
	docker compose -f $(COMPOSE_FILE) down -v

logs: ## Mostra logs do Airflow
	docker compose -f $(COMPOSE_FILE) logs -f airflow-webserver airflow-scheduler

logs-postgres: ## Mostra logs do Postgres
	docker compose -f $(COMPOSE_FILE) logs -f postgres

restart: ## Reinicia containers
	docker compose -f $(COMPOSE_FILE) restart

# ============================================================
# dbt
# ============================================================
dbt-seed: ## Roda dbt seed (carrega series_config)
	docker compose -f $(COMPOSE_FILE) run --rm dbt seed --profiles-dir $(DBT_DIR) --project-dir $(DBT_DIR)

dbt-run-silver: ## Roda modelos Silver
	docker compose -f $(COMPOSE_FILE) run --rm dbt run --select silver --profiles-dir $(DBT_DIR) --project-dir $(DBT_DIR)

dbt-run-gold: ## Roda modelos Gold
	docker compose -f $(COMPOSE_FILE) run --rm dbt run --select gold --profiles-dir $(DBT_DIR) --project-dir $(DBT_DIR)

dbt-run: dbt-run-silver dbt-run-gold ## Roda todos os modelos (silver + gold)

dbt-test-silver: ## Roda testes Silver
	docker compose -f $(COMPOSE_FILE) run --rm dbt test --select silver --profiles-dir $(DBT_DIR) --project-dir $(DBT_DIR)

dbt-test-gold: ## Roda testes Gold
	docker compose -f $(COMPOSE_FILE) run --rm dbt test --select gold --profiles-dir $(DBT_DIR) --project-dir $(DBT_DIR)

dbt-test: dbt-test-silver dbt-test-gold ## Roda todos os testes

dbt-docs: ## Gera documentação dbt
	docker compose -f $(COMPOSE_FILE) run --rm dbt docs generate --profiles-dir $(DBT_DIR) --project-dir $(DBT_DIR)

dbt-docs-serve: ## Serve documentação dbt na porta 8081
	docker compose -f $(COMPOSE_FILE) run --rm -p 8081:8080 dbt docs serve --port 8080 --profiles-dir $(DBT_DIR) --project-dir $(DBT_DIR)

dbt-full: dbt-seed dbt-run dbt-test dbt-docs ## Pipeline completo dbt

# ============================================================
# Testes
# ============================================================
test: ## Roda testes pytest
	docker compose -f $(COMPOSE_FILE) run --rm dbt pip install pytest pytest-asyncio httpx -q
	docker compose -f $(COMPOSE_FILE) run --rm -w /opt/airflow/dbt dbt python -m pytest ../tests -v

# ============================================================
# Airflow
# ============================================================
airflow-ui: ## Abre Airflow UI no navegador (Linux/Mac)
	@echo "Acesse: http://localhost:8080 (user: admin, pass: admin)"
	@xdg-open http://localhost:8080 2>/dev/null || open http://localhost:8080 2>/dev/null || echo "Abra manualmente"

airflow-cli: ## Entra no container do Airflow para comandos CLI
	docker compose -f $(COMPOSE_FILE) exec airflow-webserver bash

# ============================================================
# Banco de dados
# ============================================================
psql: ## Conecta no Postgres via psql
	docker compose -f $(COMPOSE_FILE) exec postgres psql -U airflow -d airflow

db-reset: down-v up ## Reset completo do banco (CUIDADO: apaga tudo)

# ============================================================
# Utilitários
# ============================================================
clean: ## Limpa arquivos temporários
	docker compose -f $(COMPOSE_FILE) down -v --remove-orphans 2>/dev/null || true
	docker system prune -f

status: ## Mostra status dos containers
	docker compose -f $(COMPOSE_FILE) ps

# ============================================================
# Desenvolvimento
# ============================================================
dev-up: ## Sobe apenas Postgres para desenvolvimento local
	docker compose -f $(COMPOSE_FILE) up -d postgres

dev-down: ## Para Postgres de desenvolvimento
	docker compose -f $(COMPOSE_FILE) down