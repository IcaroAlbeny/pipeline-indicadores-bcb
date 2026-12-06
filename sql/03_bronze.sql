-- Tabela Bronze: armazenamento bruto dos dados da API SGS do BCB
-- Esquema: bronze

CREATE TABLE IF NOT EXISTS bronze.sgs_raw (
    id              BIGSERIAL PRIMARY KEY,
    serie_id        INTEGER NOT NULL,
    serie_nome      VARCHAR(100) NOT NULL,
    data_referencia DATE NOT NULL,
    valor           NUMERIC(20, 6),
    dados_brutos    JSONB NOT NULL,
    _source_url     TEXT NOT NULL,
    _ingested_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    _run_id         UUID
);

-- Índices para consultas frequentes
CREATE INDEX IF NOT EXISTS idx_bronze_sgs_serie_data ON bronze.sgs_raw(serie_id, data_referencia);
CREATE INDEX IF NOT EXISTS idx_bronze_sgs_ingested_at ON bronze.sgs_raw(_ingested_at DESC);
CREATE INDEX IF NOT EXISTS idx_bronze_sgs_run_id ON bronze.sgs_raw(_run_id);

-- Constraint de unicidade para idempotência (mesma série + data = mesma linha)
-- Isso permite rodar o pipeline múltiplas vezes sem duplicar dados
ALTER TABLE bronze.sgs_raw
    DROP CONSTRAINT IF EXISTS uq_bronze_sgs_serie_data;

ALTER TABLE bronze.sgs_raw
    ADD CONSTRAINT uq_bronze_sgs_serie_data UNIQUE (serie_id, data_referencia);

-- Comentários
COMMENT ON TABLE bronze.sgs_raw IS 'Dados brutos ingeridos da API SGS do BCB. Uma linha por observação (série + data).';
COMMENT ON COLUMN bronze.sgs_raw.serie_id IS 'Código da série no SGS (ex: 1=Dólar venda, 432=Selic meta, 433=IPCA mensal)';
COMMENT ON COLUMN bronze.sgs_raw.serie_nome IS 'Nome amigável da série';
COMMENT ON COLUMN bronze.sgs_raw.data_referencia IS 'Data de referência do valor';
COMMENT ON COLUMN bronze.sgs_raw.valor IS 'Valor numérico extraído do JSON (para consultas rápidas)';
COMMENT ON COLUMN bronze.sgs_raw.dados_brutos IS 'JSON completo retornado pela API';
COMMENT ON COLUMN bronze.sgs_raw._source_url IS 'URL exata usada na requisição à API';
COMMENT ON COLUMN bronze.sgs_raw._ingested_at IS 'Timestamp de ingestão no pipeline';
COMMENT ON COLUMN bronze.sgs_raw._run_id IS 'ID da execução do pipeline (link para ops.pipeline_run_log)';

-- Grants
GRANT SELECT, INSERT, UPDATE ON bronze.sgs_raw TO etl_rw;
GRANT SELECT ON bronze.sgs_raw TO analyst_ro;
GRANT USAGE, SELECT ON SEQUENCE bronze.sgs_raw_id_seq TO etl_rw;