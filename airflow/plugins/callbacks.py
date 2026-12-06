"""
Callbacks e utilidades de log para o Airflow.
Registra início/fim de tasks e DAGs na tabela ops.pipeline_run_log.
"""

import json
import logging
from contextlib import contextmanager
from datetime import datetime
from typing import Any, Dict, Optional
from uuid import UUID

import psycopg2
from psycopg2.extras import RealDictCursor

logger = logging.getLogger(__name__)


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


@contextmanager
def db_cursor():
    """Context manager para cursor do banco."""
    conn = get_db_connection()
    try:
        yield conn.cursor()
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def fn_inicio_execucao(
    dag_id: str, task_id: str, metadados: Optional[Dict] = None
) -> UUID:
    """
    Registra início de execução no log.
    Retorna o run_id gerado.
    """
    with db_cursor() as cur:
        cur.execute(
            """
            SELECT ops.fn_inicio_execucao(%s, %s, %s)
            """,
            (dag_id, task_id, json.dumps(metadados or {})),
        )
        result = cur.fetchone()
        run_id = result["fn_inicio_execucao"]
        logger.info(
            f"Início execução registrado: run_id={run_id}, dag_id={dag_id}, task_id={task_id}"
        )
        return run_id


def fn_fim_execucao(
    run_id: UUID,
    status: str,
    linhas_lidas: int = 0,
    linhas_gravadas: int = 0,
    erro: Optional[str] = None,
    metadados: Optional[Dict] = None,
) -> None:
    """
    Registra fim de execução no log.
    """
    with db_cursor() as cur:
        cur.execute(
            """
            SELECT ops.fn_fim_execucao(%s, %s, %s, %s, %s, %s)
            """,
            (
                str(run_id),
                status,
                linhas_lidas,
                linhas_gravadas,
                erro,
                json.dumps(metadados or {}),
            ),
        )
        logger.info(f"Fim execução registrado: run_id={run_id}, status={status}")


def on_failure_callback(context: Dict[str, Any]) -> None:
    """
    Callback de falha para tasks/DAGs.
    Registra o erro no log de execução.
    """
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exception = context.get("exception")

    dag_id = ti.dag_id if ti else (dag_run.dag_id if dag_run else "unknown")
    task_id = ti.task_id if ti else "dag_level"

    # Tenta recuperar run_id do XCom ou metadados
    run_id = None
    if ti:
        run_id = ti.xcom_pull(key="run_id", task_ids=task_id)

    erro_msg = str(exception) if exception else "Falha desconhecida"
    logger.error(f"Falha na task {task_id} da DAG {dag_id}: {erro_msg}")

    if run_id:
        try:
            fn_fim_execucao(
                run_id=run_id,
                status="failed",
                erro=erro_msg[:1000],  # Limita tamanho
                metadados={"failed_at": datetime.utcnow().isoformat()},
            )
        except Exception as e:
            logger.error(f"Erro ao registrar falha no log: {e}")


def on_success_callback(context: Dict[str, Any]) -> None:
    """
    Callback de sucesso para tasks.
    """
    ti = context.get("task_instance")
    if not ti:
        return

    run_id = ti.xcom_pull(key="run_id", task_ids=ti.task_id)
    if run_id:
        try:
            # Linhas gravadas podem vir do XCom
            linhas_gravadas = (
                ti.xcom_pull(key="linhas_gravadas", task_ids=ti.task_id) or 0
            )
            fn_fim_execucao(
                run_id=run_id,
                status="success",
                linhas_gravadas=linhas_gravadas,
                metadados={"completed_at": datetime.utcnow().isoformat()},
            )
        except Exception as e:
            logger.error(f"Erro ao registrar sucesso no log: {e}")


def on_retry_callback(context: Dict[str, Any]) -> None:
    """
    Callback de retry para tasks.
    """
    ti = context.get("task_instance")
    if not ti:
        return

    run_id = ti.xcom_pull(key="run_id", task_ids=ti.task_id)
    if run_id:
        try:
            fn_fim_execucao(
                run_id=run_id,
                status="running",  # Mantém como running, será atualizado no fim
                metadados={
                    "retry_number": ti.try_number,
                    "retried_at": datetime.utcnow().isoformat(),
                },
            )
        except Exception as e:
            logger.error(f"Erro ao registrar retry no log: {e}")
