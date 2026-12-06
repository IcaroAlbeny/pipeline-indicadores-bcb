"""
FastAPI para consulta dos indicadores econômicos do BCB.

Endpoints:
- GET /health - Health check
- GET /indicadores/{serie_id} - Série temporal de um indicador
- GET /indicadores/{serie_id}/variacao - Variação percentual
- GET /execucoes - Log de execuções do pipeline
- GET /execucoes/{run_id} - Detalhes de uma execução
"""

import os
from contextlib import asynccontextmanager
from datetime import date, datetime
from typing import List, Optional
from uuid import UUID

import asyncpg
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

# Configuração do banco
DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://airflow:airflow@postgres:5432/airflow"
)

pool: Optional[asyncpg.Pool] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Gerencia ciclo de vida da conexão com banco."""
    global pool
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=2, max_size=10)
    yield
    await pool.close()


app = FastAPI(
    title="BCB Indicadores API",
    description="API para consulta de indicadores econômicos do Banco Central do Brasil",
    version="1.0.0",
    lifespan=lifespan,
)


# ============================================================
# Models Pydantic
# ============================================================
class HealthResponse(BaseModel):
    status: str = "ok"
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    database: str = "connected"


class IndicadorResponse(BaseModel):
    data_referencia: date
    valor: float
    serie_nome: str
    unidade: str


class VariacaoResponse(BaseModel):
    data_referencia: date
    valor: float
    valor_anterior: Optional[float]
    variacao_abs: Optional[float]
    variacao_pct: Optional[float]
    serie_nome: str
    unidade: str


class ExecucaoResponse(BaseModel):
    run_id: UUID
    dag_id: str
    task_id: Optional[str]
    status: str
    linhas_lidas: int
    linhas_gravadas: int
    inicio: datetime
    fim: Optional[datetime]
    erro: Optional[str]
    duracao_segundos: Optional[int]


class QualityResultResponse(BaseModel):
    id: int
    run_id: UUID
    test_name: str
    table_name: str
    column_name: Optional[str]
    status: str
    message: Optional[str]
    rows_affected: Optional[int]
    executed_at: datetime


# ============================================================
# Helpers
# ============================================================
async def fetch_one(query: str, *args):
    async with pool.acquire() as conn:
        return await conn.fetchrow(query, *args)


async def fetch_all(query: str, *args):
    async with pool.acquire() as conn:
        return await conn.fetch(query, *args)


# ============================================================
# Endpoints
# ============================================================
@app.get("/health", response_model=HealthResponse, tags=["Health"])
async def health_check():
    """Health check da API e banco de dados."""
    try:
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
        return HealthResponse(database="connected")
    except Exception as e:
        return HealthResponse(status="degraded", database=f"error: {str(e)}")


@app.get(
    "/indicadores/{serie_id}",
    response_model=List[IndicadorResponse],
    tags=["Indicadores"],
)
async def get_indicador(
    serie_id: int,
    data_inicio: Optional[date] = Query(None, description="Data inicial (YYYY-MM-DD)"),
    data_fim: Optional[date] = Query(None, description="Data final (YYYY-MM-DD)"),
    limit: int = Query(1000, ge=1, le=10000, description="Limite de registros"),
):
    """
    Retorna série temporal de um indicador.

    Série IDs:
    - 1: Dólar Venda
    - 432: Selic Meta
    - 433: IPCA Mensal
    """
    query = """
        SELECT
            dd.data_referencia,
            f.valor,
            ds.serie_nome,
            ds.unidade
        FROM gold.fct_indicador f
        INNER JOIN gold.dim_serie ds ON f.sk_serie = ds.sk_serie
        INNER JOIN gold.dim_data dd ON f.sk_data = dd.sk_data
        WHERE ds.serie_id = $1
    """
    params = [serie_id]
    param_idx = 2

    if data_inicio:
        query += f" AND dd.data_referencia >= ${param_idx}"
        params.append(data_inicio)
        param_idx += 1

    if data_fim:
        query += f" AND dd.data_referencia <= ${param_idx}"
        params.append(data_fim)
        param_idx += 1

    query += f" ORDER BY dd.data_referencia DESC LIMIT ${param_idx}"
    params.append(limit)

    rows = await fetch_all(query, *params)

    if not rows:
        raise HTTPException(
            status_code=404, detail=f"Série {serie_id} não encontrada ou sem dados"
        )

    return [
        IndicadorResponse(
            data_referencia=r["data_referencia"],
            valor=float(r["valor"]),
            serie_nome=r["serie_nome"],
            unidade=r["unidade"],
        )
        for r in rows
    ]


@app.get(
    "/indicadores/{serie_id}/variacao",
    response_model=List[VariacaoResponse],
    tags=["Indicadores"],
)
async def get_variacao(
    serie_id: int,
    data_inicio: Optional[date] = Query(None, description="Data inicial (YYYY-MM-DD)"),
    data_fim: Optional[date] = Query(None, description="Data final (YYYY-MM-DD)"),
    limit: int = Query(1000, ge=1, le=10000, description="Limite de registros"),
):
    """
    Retorna variação percentual e absoluta de um indicador.
    """
    query = """
        SELECT
            mv.data_referencia,
            mv.valor,
            mv.valor_anterior,
            mv.variacao_abs,
            mv.variacao_pct,
            mv.serie_nome,
            mv.unidade
        FROM gold.mart_variacao mv
        WHERE mv.serie_id = $1
    """
    params = [serie_id]
    param_idx = 2

    if data_inicio:
        query += f" AND mv.data_referencia >= ${param_idx}"
        params.append(data_inicio)
        param_idx += 1

    if data_fim:
        query += f" AND mv.data_referencia <= ${param_idx}"
        params.append(data_fim)
        param_idx += 1

    query += f" ORDER BY mv.data_referencia DESC LIMIT ${param_idx}"
    params.append(limit)

    rows = await fetch_all(query, *params)

    if not rows:
        raise HTTPException(
            status_code=404, detail=f"Variação para série {serie_id} não encontrada"
        )

    return [
        VariacaoResponse(
            data_referencia=r["data_referencia"],
            valor=float(r["valor"]),
            valor_anterior=float(r["valor_anterior"]) if r["valor_anterior"] else None,
            variacao_abs=float(r["variacao_abs"]) if r["variacao_abs"] else None,
            variacao_pct=float(r["variacao_pct"]) if r["variacao_pct"] else None,
            serie_nome=r["serie_nome"],
            unidade=r["unidade"],
        )
        for r in rows
    ]


@app.get("/execucoes", response_model=List[ExecucaoResponse], tags=["Operações"])
async def list_execucoes(
    dag_id: Optional[str] = Query(None, description="Filtrar por DAG"),
    status: Optional[str] = Query(None, description="Filtrar por status"),
    limit: int = Query(50, ge=1, le=200, description="Limite de registros"),
):
    """Lista execuções do pipeline (nível DAG)."""
    query = "SELECT * FROM ops.v_ultima_execucao"
    params = []
    conditions = []

    if dag_id:
        conditions.append(f"dag_id = ${len(params) + 1}")
        params.append(dag_id)

    if status:
        conditions.append(f"status = ${len(params) + 1}")
        params.append(status)

    if conditions:
        query += " WHERE " + " AND ".join(conditions)

    query += f" LIMIT ${len(params) + 1}"
    params.append(limit)

    rows = await fetch_all(query, *params)

    return [
        ExecucaoResponse(
            run_id=r["run_id"],
            dag_id=r["dag_id"],
            task_id=r["task_id"],
            status=r["status"],
            linhas_lidas=r["linhas_lidas"],
            linhas_gravadas=r["linhas_gravadas"],
            inicio=r["inicio"],
            fim=r["fim"],
            erro=r["erro"],
            duracao_segundos=r["duracao_segundos"],
        )
        for r in rows
    ]


@app.get("/execucoes/{run_id}", response_model=ExecucaoResponse, tags=["Operações"])
async def get_execucao(run_id: UUID):
    """Detalhes de uma execução específica (inclui tasks)."""
    row = await fetch_one(
        "SELECT * FROM ops.pipeline_run_log WHERE run_id = $1", run_id
    )

    if not row:
        raise HTTPException(status_code=404, detail="Execução não encontrada")

    return ExecucaoResponse(**row)


@app.get(
    "/execucoes/{run_id}/quality",
    response_model=List[QualityResultResponse],
    tags=["Operações"],
)
async def get_quality_results(run_id: UUID):
    """Resultados de qualidade de uma execução."""
    rows = await fetch_all(
        "SELECT * FROM ops.data_quality_results WHERE run_id = $1 ORDER BY executed_at",
        run_id,
    )

    return [QualityResultResponse(**r) for r in rows]


@app.get("/quality/summary", tags=["Operações"])
async def quality_summary():
    """Resumo de qualidade por tabela."""
    rows = await fetch_all("SELECT * FROM ops.v_quality_summary")
    return [dict(r) for r in rows]


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)
