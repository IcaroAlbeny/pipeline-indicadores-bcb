-- Tabelas e funções operacionais para log de execução do pipeline
-- Esquema: ops

-- Tabela principal de log de execução do pipeline
CREATE TABLE IF NOT EXISTS ops.pipeline_run_log (
    run_id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    dag_id           VARCHAR(100) NOT NULL,
    task_id          VARCHAR(100),
    status           VARCHAR(20) NOT NULL CHECK (status IN ('running', 'success', 'failed', 'skipped')),
    linhas_lidas     BIGINT DEFAULT 0,
    linhas_gravadas  BIGINT DEFAULT 0,
    inicio           TIMESTAMPTZ NOT NULL DEFAULT now(),
    fim              TIMESTAMPTZ,
    erro             TEXT,
    metadados        JSONB DEFAULT '{}'::jsonb,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Índices para consultas frequentes
CREATE INDEX IF NOT EXISTS idx_pipeline_run_log_dag_id ON ops.pipeline_run_log(dag_id);
CREATE INDEX IF NOT EXISTS idx_pipeline_run_log_status ON ops.pipeline_run_log(status);
CREATE INDEX IF NOT EXISTS idx_pipeline_run_log_inicio ON ops.pipeline_run_log(inicio DESC);
CREATE INDEX IF NOT EXISTS idx_pipeline_run_log_task_id ON ops.pipeline_run_log(task_id);

-- Tabela de resultados de qualidade de dados
CREATE TABLE IF NOT EXISTS ops.data_quality_results (
    id               BIGSERIAL PRIMARY KEY,
    run_id           UUID NOT NULL REFERENCES ops.pipeline_run_log(run_id),
    test_name        VARCHAR(200) NOT NULL,
    table_name       VARCHAR(100) NOT NULL,
    column_name      VARCHAR(100),
    status           VARCHAR(20) NOT NULL CHECK (status IN ('pass', 'fail', 'warn')),
    message          TEXT,
    rows_affected    BIGINT,
    executed_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_dq_results_run_id ON ops.data_quality_results(run_id);
CREATE INDEX IF NOT EXISTS idx_dq_results_table ON ops.data_quality_results(table_name);
CREATE INDEX IF NOT EXISTS idx_dq_results_status ON ops.data_quality_results(status);

-- Função para registrar início de execução
CREATE OR REPLACE FUNCTION ops.fn_inicio_execucao(
    p_dag_id  VARCHAR,
    p_task_id VARCHAR,
    p_metadados JSONB DEFAULT '{}'::jsonb
) RETURNS UUID AS $$
DECLARE
    v_run_id UUID;
BEGIN
    INSERT INTO ops.pipeline_run_log (dag_id, task_id, status, metadados, inicio)
    VALUES (p_dag_id, p_task_id, 'running', p_metadados, now())
    RETURNING run_id INTO v_run_id;

    RETURN v_run_id;
END;
$$ LANGUAGE plpgsql SECURITY DEFINER;

COMMENT ON FUNCTION ops.fn_inicio_execucao IS 'Registra início de uma task no log de execução. Retorna run_id para uso no fn_fim_execucao.';

-- Função para registrar fim de execução
CREATE OR REPLACE FUNCTION ops.fn_fim_execucao(
    p_run_id       UUID,
    p_status       VARCHAR,
    p_linhas_lidas BIGINT DEFAULT 0,
    p_linhas_gravadas BIGINT DEFAULT 0,
    p_erro         TEXT DEFAULT NULL,
    p_metadados    JSONB DEFAULT '{}'::jsonb
) RETURNS VOID AS $$
BEGIN
    UPDATE ops.pipeline_run_log
    SET status          = p_status,
        linhas_lidas    = p_linhas_lidas,
        linhas_gravadas = p_linhas_gravadas,
        fim             = now(),
        erro            = p_erro,
        metadados       = pipeline_run_log.metadados || p_metadados
    WHERE run_id = p_run_id;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'Run_id % não encontrado em ops.pipeline_run_log', p_run_id;
    END IF;
END;
$$ LANGUAGE plpgsql SECURITY DEFINER;

COMMENT ON FUNCTION ops.fn_fim_execucao IS 'Atualiza o log de execução com status final, contagens e erro (se houver).';

-- Função para registrar resultado de teste de qualidade
CREATE OR REPLACE FUNCTION ops.fn_registra_qualidade(
    p_run_id       UUID,
    p_test_name    VARCHAR,
    p_table_name   VARCHAR,
    p_column_name  VARCHAR DEFAULT NULL,
    p_status       VARCHAR,
    p_message      TEXT DEFAULT NULL,
    p_rows_affected BIGINT DEFAULT NULL
) RETURNS VOID AS $$
BEGIN
    INSERT INTO ops.data_quality_results (run_id, test_name, table_name, column_name, status, message, rows_affected)
    VALUES (p_run_id, p_test_name, p_table_name, p_column_name, p_status, p_message, p_rows_affected);
END;
$$ LANGUAGE plpgsql SECURITY DEFINER;

COMMENT ON FUNCTION ops.fn_registra_qualidade IS 'Registra resultado de um teste de qualidade de dados vinculado a um run_id.';

-- View para facilitar consulta de última execução por DAG
CREATE OR REPLACE VIEW ops.v_ultima_execucao AS
SELECT DISTINCT ON (dag_id)
    run_id,
    dag_id,
    task_id,
    status,
    linhas_lidas,
    linhas_gravadas,
    inicio,
    fim,
    erro,
    EXTRACT(EPOCH FROM (fim - inicio))::BIGINT AS duracao_segundos
FROM ops.pipeline_run_log
WHERE task_id IS NULL  -- apenas nível DAG
ORDER BY dag_id, inicio DESC;

COMMENT ON VIEW ops.v_ultima_execucao IS 'Última execução de cada DAG (nível DAG, não tasks individuais).';

-- View para estatísticas de qualidade
CREATE OR REPLACE VIEW ops.v_quality_summary AS
SELECT
    table_name,
    COUNT(*) AS total_tests,
    COUNT(*) FILTER (WHERE status = 'pass') AS passed,
    COUNT(*) FILTER (WHERE status = 'fail') AS failed,
    COUNT(*) FILTER (WHERE status = 'warn') AS warned,
    MAX(executed_at) AS last_check
FROM ops.data_quality_results
GROUP BY table_name
ORDER BY table_name;

COMMENT ON VIEW ops.v_quality_summary IS 'Resumo de qualidade por tabela (últimos resultados).';

-- Grants para as roles
GRANT SELECT, INSERT, UPDATE ON ops.pipeline_run_log TO etl_rw;
GRANT SELECT ON ops.pipeline_run_log TO analyst_ro;
GRANT SELECT, INSERT ON ops.data_quality_results TO etl_rw;
GRANT SELECT ON ops.data_quality_results TO analyst_ro;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ops TO etl_rw;
GRANT EXECUTE ON FUNCTION ops.fn_inicio_execucao TO etl_rw;
GRANT EXECUTE ON FUNCTION ops.fn_fim_execucao TO etl_rw;
GRANT EXECUTE ON FUNCTION ops.fn_registra_qualidade TO etl_rw;
GRANT SELECT ON ops.v_ultima_execucao TO analyst_ro;
GRANT SELECT ON ops.v_quality_summary TO analyst_ro;