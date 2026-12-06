-- Esquemas e Roles para o Pipeline de Indicadores BCB
-- Executado automaticamente na inicialização do PostgreSQL

-- Criação de esquemas
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ops;

-- Roles de acesso
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'etl_rw') THEN
        CREATE ROLE etl_rw WITH LOGIN PASSWORD 'etl_rw_password';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'analyst_ro') THEN
        CREATE ROLE analyst_ro WITH LOGIN PASSWORD 'analyst_ro_password';
    END IF;
END
$$;

-- Permissões para etl_rw (escrita em bronze/silver/gold, leitura em ops)
GRANT USAGE ON SCHEMA bronze, silver, gold, ops TO etl_rw;
GRANT CREATE ON SCHEMA bronze, silver, gold TO etl_rw;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA bronze, silver, gold TO etl_rw;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA bronze, silver, gold TO etl_rw;
ALTER DEFAULT PRIVILEGES IN SCHEMA bronze, silver, gold GRANT ALL PRIVILEGES ON TABLES TO etl_rw;
ALTER DEFAULT PRIVILEGES IN SCHEMA bronze, silver, gold GRANT ALL PRIVILEGES ON SEQUENCES TO etl_rw;

-- Permissões para analyst_ro (somente leitura em gold e ops)
GRANT USAGE ON SCHEMA gold, ops TO analyst_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA gold, ops TO analyst_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA gold, ops GRANT SELECT ON TABLES TO analyst_ro;

-- Comentários nos esquemas
COMMENT ON SCHEMA bronze IS 'Camada Bronze: dados brutos ingeridos da API SGS do BCB (JSON em jsonb)';
COMMENT ON SCHEMA silver IS 'Camada Silver: dados tipados, deduplicados e padronizados via dbt';
COMMENT ON SCHEMA gold IS 'Camada Gold: dimensões, fatos e marts analíticos via dbt';
COMMENT ON SCHEMA ops IS 'Esquema operacional: logs de execução e resultados de qualidade';