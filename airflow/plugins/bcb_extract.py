"""
Módulo de extração e carga da API SGS do BCB.
"""

import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import List
from uuid import UUID

import requests
import psycopg2
from psycopg2.extras import RealDictCursor, execute_values

logger = logging.getLogger(__name__)


@dataclass
class SerieConfig:
    """Configuração de uma série do SGS."""

    serie_id: int
    serie_nome: str
    codigo_sgs: int
    unidade: str
    frequencia: str
    valor_min: float
    valor_max: float


# Configuração das séries (pode vir de variável do Airflow ou seed dbt)
SERIES_CONFIG = [
    SerieConfig(1, "Dolar Venda", 1, "BRL/USD", "daily", 0.5, 20.0),
    SerieConfig(432, "Selic Meta", 432, "% a.a.", "daily", 0.0, 50.0),
    SerieConfig(433, "IPCA Mensal", 433, "%", "monthly", -5.0, 20.0),
]

SGS_BASE_URL = (
    "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados?formato=json"
)

# Headers para evitar 406 da API BCB
SGS_HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; BCB-Pipeline/1.0; +https://github.com/IcaroAlbeny/pipeline-indicadores-bcb)",
    "Accept": "application/json",
}


def get_db_connection():
    """Retorna conexão com o banco PostgreSQL."""
    return psycopg2.connect(
        host="postgres",
        port=5432,
        user="airflow",
        password="airflow",
        database="airflow",
        cursor_factory=RealDictCursor,
    )


def fetch_serie_data(codigo_sgs: int) -> List[dict]:
    """
    Busca dados de uma série na API SGS do BCB.
    Retorna lista de dicionários com 'data' e 'valor'.
    """
    url = SGS_BASE_URL.format(codigo=codigo_sgs)
    logger.info(f"Buscando dados da série {codigo_sgs} em {url}")

    response = requests.get(url, timeout=30, headers=SGS_HEADERS)
    response.raise_for_status()

    data = response.json()
    logger.info(f"Recebidos {len(data)} registros da série {codigo_sgs}")
    return data


def load_bronze(serie: SerieConfig, dados: List[dict], run_id: UUID) -> int:
    """
    Carrega dados brutos na tabela bronze.sgs_raw.
    Retorna número de linhas inseridas/atualizadas.
    Idempotente: usa ON CONFLICT para evitar duplicatas.
    """
    if not dados:
        logger.warning(f"Nenhum dado para carregar para série {serie.serie_id}")
        return 0

    # Prepara dados para bulk insert
    records = []
    for item in dados:
        try:
            data_ref = datetime.strptime(item["data"], "%d/%m/%Y").date()
            valor = float(item["valor"]) if item["valor"] else None
        except (ValueError, KeyError) as e:
            logger.warning(f"Item inválido ignorado: {item}, erro: {e}")
            continue

        registros = {
            "serie_id": serie.serie_id,
            "serie_nome": serie.serie_nome,
            "data_referencia": data_ref,
            "valor": valor,
            "dados_brutos": json.dumps(item, ensure_ascii=False),
            "_source_url": SGS_BASE_URL.format(codigo=serie.codigo_sgs),
            "_run_id": str(run_id),
        }
        records.append(registros)

    if not records:
        return 0

    insert_sql = """
        INSERT INTO bronze.sgs_raw (
            serie_id, serie_nome, data_referencia, valor,
            dados_brutos, _source_url, _run_id
        ) VALUES %s
        ON CONFLICT (serie_id, data_referencia) DO UPDATE SET
            valor = EXCLUDED.valor,
            dados_brutos = EXCLUDED.dados_brutos,
            _source_url = EXCLUDED._source_url,
            _run_id = EXCLUDED._run_id,
            _ingested_at = NOW()
    """

    with get_db_connection() as conn:
        with conn.cursor() as cur:
            execute_values(
                cur,
                insert_sql,
                [
                    (
                        r["serie_id"],
                        r["serie_nome"],
                        r["data_referencia"],
                        r["valor"],
                        r["dados_brutos"],
                        r["_source_url"],
                        r["_run_id"],
                    )
                    for r in records
                ],
            )
            conn.commit()
            linhas_afetadas = cur.rowcount
            logger.info(
                f"Carregadas {linhas_afetadas} linhas para bronze.sgs_raw (série {serie.serie_id})"
            )
            return linhas_afetadas


def extract_and_load_serie(serie: SerieConfig, run_id: UUID) -> dict:
    """
    Extrai da API e carrega no Bronze para uma série.
    Retorna dict com métricas.
    """
    dados = fetch_serie_data(serie.codigo_sgs)
    linhas_gravadas = load_bronze(serie, dados, run_id)

    return {
        "serie_id": serie.serie_id,
        "serie_nome": serie.serie_nome,
        "linhas_lidas": len(dados),
        "linhas_gravadas": linhas_gravadas,
    }


def run_dbt(command: str, project_dir: str = "/opt/airflow/dbt") -> dict:
    """
    Executa comando dbt via subprocess.
    Retorna dict com resultado.
    """
    import subprocess

    cmd = ["dbt", command, "--project-dir", project_dir, "--profiles-dir", project_dir]
    logger.info(f"Executando: {' '.join(cmd)}")

    result = subprocess.run(cmd, capture_output=True, text=True, timeout=600)

    return {
        "command": command,
        "returncode": result.returncode,
        "stdout": result.stdout[-5000:],  # Últimos 5000 chars
        "stderr": result.stderr[-5000:],
        "success": result.returncode == 0,
    }
