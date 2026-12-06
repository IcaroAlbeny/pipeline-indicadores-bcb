# Pipeline de Indicadores Econômicos do BCB

> **Arquitetura Medalhão (Bronze → Silver → Gold)** com Airflow, PostgreSQL, dbt e Docker.
> Projeto único que cobre requisitos das vagas **Frete** (dbt, Data Lake/DW) e **Makasí** (Airflow, PostgreSQL, Functions).

[![CI](https://github.com/SEU_USUARIO/pipeline-indicadores-bcb/actions/workflows/ci.yml/badge.svg)](https://github.com/SEU_USUARIO/pipeline-indicadores-bcb/actions/workflows/ci.yml)
[![Daily Pipeline](https://github.com/SEU_USUARIO/pipeline-indicadores-bcb/actions/workflows/pages.yml/badge.svg)](https://github.com/SEU_USUARIO/pipeline-indicadores-bcb/actions/workflows/pages.yml)
[![Docker](https://github.com/SEU_USUARIO/pipeline-indicadores-bcb/actions/workflows/docker.yml/badge.svg)](https://github.com/SEU_USUARIO/pipeline-indicadores-bcb/actions/workflows/docker.yml)
[![dbt Docs](https://img.shields.io/badge/dbt%20docs-GitHub%20Pages-blue)](https://SEU_USUARIO.github.io/pipeline-indicadores-bcb/)

---

## 📊 Visão Geral

Este pipeline ingere dados públicos da **API SGS do Banco Central do Brasil** (Dólar, Selic, IPCA), processa através das camadas medalhão e expõe para consumo analítico e via API REST.

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   API BCB   │───▶│   BRONZE    │───▶│   SILVER    │───▶│    GOLD     │
│   (SGS)     │    │  (JSONB)    │    │  (dbt)      │    │  (dbt)      │
└─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘
       │                                    │                    │
       │                                    ▼                    ▼
       │                          ┌─────────────┐         ┌─────────────┐
       └─────────────────────────▶│     OPS     │◀────────│  FastAPI    │
                                  │  (Log/Qual) │         │   (REST)    │
                                  └─────────────┘         └─────────────┘
```

### Séries Coletadas

| Série ID | Nome | Código SGS | Unidade | Frequência | Faixa Esperada |
|----------|------|------------|---------|------------|----------------|
| 1 | Dólar Venda | 1 | BRL/USD | Diária | 0,5 – 20 |
| 432 | Selic Meta | 432 | % a.a. | Diária | 0 – 50 |
| 433 | IPCA Mensal | 433 | % | Mensal | -5 – 20 |

---

## 🏗️ Arquitetura

### Camadas

| Camada | Esquema | Tecnologia | Descrição |
|--------|---------|------------|-----------|
| **Bronze** | `bronze` | Python + Airflow | JSON bruto em `jsonb` + metadados (`_ingested_at`, `_source_url`, `_run_id`) |
| **Silver** | `silver` | dbt (SQL) | Dados tipados, deduplicados, validados (faixas por série) |
| **Gold** | `gold` | dbt (SQL) | `dim_serie`, `dim_data`, `fct_indicador`, `mart_variacao` |
| **Ops** | `ops` | PL/pgSQL | Log de execução (`pipeline_run_log`), qualidade (`data_quality_results`), functions |

### Qualidade & Observabilidade

- **dbt tests**: `not_null`, `unique`, `accepted_values`, `relationships`, `freshness`, `valor_range`
- **Log estruturado**: Cada task registra `run_id`, `status`, `linhas_lidas/gravadas`, `inicio/fim`, `erro`
- **Callbacks Airflow**: `on_failure_callback`, `on_success_callback`, `on_retry_callback`
- **Idempotência**: `ON CONFLICT (serie_id, data_referencia)` no Bronze

### Governança & Segurança

- **Roles Postgres**: `etl_rw` (escrita Bronze/Silver/Gold), `analyst_ro` (leitura Gold/Ops)
- **Segredos**: `.env` local + GitHub Secrets (nunca no código)
- **LGPD**: Dados públicos, sem PII. Se houvesse: mascaramento + controle de acesso por role

---

## 🚀 Quick Start

### Pré-requisitos

- Docker + Docker Compose v2
- Make (opcional, mas recomendado)
- Git

### Subir o ambiente

```bash
# Clone o repositório
git clone https://github.com/SEU_USUARIO/pipeline-indicadores-bcb.git
cd pipeline-indicadores-bcb

# Configure variáveis (copie e ajuste se necessário)
cp .env.example .env

# Sobe tudo (Postgres, Airflow Webserver, Airflow Scheduler, dbt)
make up

# Aguarde ~2 min e acesse Airflow UI
make airflow-ui
# http://localhost:8080  (user: admin / pass: admin)
```

### Rodar o pipeline manualmente

No Airflow UI: trigger a DAG `dag_indicadores_bcb`.

Ou via linha de comando (apenas dbt, após extração):

```bash
# Carrega seed (config de séries)
make dbt-seed

# Roda modelos Silver + Gold + Testes + Docs
make dbt-full

# Serve documentação dbt
make dbt-docs-serve
# http://localhost:8081
```

### Verificar dados

```bash
# Conecta no Postgres
make psql

-- Últimas execuções
SELECT * FROM ops.v_ultima_execucao;

-- Dados Gold
SELECT * FROM gold.mart_variacao LIMIT 20;

-- Qualidade
SELECT * FROM ops.v_quality_summary;
```

---

## 📁 Estrutura do Repositório

```
pipeline-indicadores-bcb/
├── .github/workflows/
│   ├── ci.yml          # Lint, pytest, dbt build a cada push/PR
│   ├── pages.yml       # Pipeline diário + publica dbt docs no GitHub Pages
│   └── docker.yml      # Publica imagens no GHCR ao fazer tag/release
├── airflow/
│   ├── dags/
│   │   └── dag_indicadores_bcb.py   # DAG principal
│   └── plugins/
│       ├── callbacks.py              # Log de execução (início/fim/falha)
│       └── bcb_extract.py            # Extração API SGS + carga Bronze
├── dbt/
│   ├── models/
│   │   ├── silver/
│   │   │   └── sgs_tipado.sql       # Silver: tipado, deduplicado, validado
│   │   └── gold/
│   │       ├── dim_serie.sql         # Dimensão série
│   │       ├── dim_data.sql          # Dimensão data/calendário
│   │       ├── fct_indicador.sql     # Fato indicadores
│   │       ├── mart_variacao.sql     # Mart variação % e absoluta
│   │       └── schema.yml            # Documentação + testes Gold
│   ├── seeds/
│   │   └── series_config.csv         # Config das séries (limites, unidade)
│   ├── tests/
│   │   ├── test_freshness.sql        # Teste custom: frescor dos dados
│   │   └── test_valor_range.sql      # Teste custom: faixa por série
│   ├── macros/
│   │   └── register_quality_result.sql # Macro: registra qualidade no ops
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── requirements.txt
├── sql/
│   ├── 01_schemas_roles.sql          # Schemas + Roles (etl_rw, analyst_ro)
│   ├── 02_ops_log.sql                # Tabelas log + Functions PL/pgSQL
│   └── 03_bronze.sql                 # Tabela bronze.sgs_raw
├── api/
│   ├── main.py                       # FastAPI: /health, /indicadores, /execucoes
│   ├── requirements.txt
│   └── Dockerfile
├── docker/
│   ├── Dockerfile.dbt
│   └── Dockerfile.api
├── tests/                            # Pytest (opcional)
├── docker-compose.yml
├── Makefile                          # Comandos úteis (make up, make test, etc.)
├── .env.example
├── .gitignore
└── README.md
```

---

## ⚙️ GitHub Actions

| Workflow | Trigger | O que faz |
|----------|---------|-----------|
| `ci.yml` | Push/PR | Ruff lint, pytest, sobe Postgres, roda `dbt seed → run → test`, testa import da DAG |
| `pages.yml` | Diário (cron) + manual | Extrai da API → dbt completo → gera `dbt docs` → publica no **GitHub Pages** |
| `docker.yml` | Tag `v*` | Build + push imagens `dbt` e `api` para **GHCR** |

> **Nota**: O GitHub Actions **não substitui** o agendador do Airflow. O Airflow roda localmente via `docker compose up`. O Actions garante que o projeto **sempre builda/testa** e publica a documentação num link público para recrutadores.

Acesse a documentação dbt em: `https://SEU_USUARIO.github.io/pipeline-indicadores-bcb/`

---

## 🧪 Testes

```bash
# Via Make (dentro do container dbt)
make test

# Ou direto no container
docker compose run --rm dbt python -m pytest ../tests -v
```

Testes incluem:
- Validação de modelos dbt (schema, relationships)
- Testes customizados: `freshness`, `valor_range`
- Import da DAG Airflow sem erros

---

## 📚 Documentação dbt

```bash
# Gera e serve localmente
make dbt-docs-serve
# Abre em http://localhost:8081
```

Inclui:
- **Catálogo**: Descrição de todas as colunas (Silver + Gold)
- **Linhagem**: Grafo de dependências Bronze → Silver → Gold
- **Testes**: Status de cada teste por modelo

---

## 🔧 Desenvolvimento

### Adicionar nova série

1. Edite `dbt/seeds/series_config.csv`
2. Edite `airflow/plugins/bcb_extract.py` → lista `SERIES_CONFIG`
3. Rode `make dbt-seed` e `make dbt-run-silver`

### Alterar faixa de validação

Edite `valor_min`/`valor_max` em `dbt/seeds/series_config.csv` → `make dbt-seed`.

### Ver logs do Airflow

```bash
make logs
```

---

## 📋 Checklist de Entrevista

| Tópico | Onde Mostrar |
|--------|--------------|
| **Airflow** | `airflow/dags/dag_indicadores_bcb.py` – tasks por série, retries, callbacks, XCom, idempotência |
| **PostgreSQL + Functions** | `sql/02_ops_log.sql` – `fn_inicio_execucao`, `fn_fim_execucao`, `fn_registra_qualidade`, views |
| **Medalhão** | `sql/03_bronze.sql` → `dbt/models/silver/` → `dbt/models/gold/` |
| **dbt** | `dbt_project.yml`, models Silver/Gold, seeds, tests custom, macros, docs |
| **Qualidade** | `ops.data_quality_results`, testes `freshness`/`valor_range`, `v_quality_summary` |
| **Governança** | Roles `etl_rw`/`analyst_ro` em `sql/01_schemas_roles.sql`, LGPD no README |
| **Docker/CI/CD** | `docker-compose.yml`, 3 workflows, `Makefile` |
| **FastAPI** | `api/main.py` – endpoints tipados, asyncpg, health check |

---

## 🗺️ Roadmap (Opcional)

- [ ] Snapshot dbt para histórico de mudanças em `dim_serie`
- [ ] Testes de contrato (dbt contracts) nas models Gold
- [ ] Alertas de frescor via webhook (Slack/Email) no callback de falha
- [ ] Particionamento de `bronze.sgs_raw` por `serie_id` ou mês
- [ ] CI com `dbt check` (compilação sem rodar) para PRs rápidos

---

## 📄 Licença

MIT – Uso livre para fins educacionais e profissionais.

---

## 🤝 Contato

Desenvolvido como projeto de portfólio para vagas de **Engenharia de Dados**.

- LinkedIn: [seu-linkedin](https://linkedin.com/in/seu-usuario)
- GitHub: [@SEU_USUARIO](https://github.com/SEU_USUARIO)

---

> **Dica**: Rode, quebre de propósito e conserte. Na entrevista, conte a história do **log de execução** – você já fazia isso nos seus scripts e levou para um projeto padrão de mercado.