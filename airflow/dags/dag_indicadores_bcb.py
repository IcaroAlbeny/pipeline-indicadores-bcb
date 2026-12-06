"""
DAG Principal: Pipeline de Indicadores Econômicos do BCB.

Arquitetura Medalhão:
- Bronze: JSON bruto da API SGS (jsonb)
- Silver: dbt - tipado, deduplicado, validado
- Gold: dbt - dimensões, fatos, marts
- Ops: Log de execução e qualidade

Agendamento: Diário às 06:00 UTC
"""

from datetime import datetime, timedelta
from uuid import UUID

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Importa plugins locais
import sys

sys.path.append("/opt/airflow/plugins")

from callbacks import (
    fn_inicio_execucao,
    fn_fim_execucao,
    on_failure_callback,
    on_success_callback,
)
from bcb_extract import SERIES_CONFIG, extract_and_load_serie, run_dbt

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_failure_callback,
    "on_success_callback": on_success_callback,
}

with DAG(
    dag_id="dag_indicadores_bcb",
    description="Pipeline medalhão de indicadores BCB (Dólar, Selic, IPCA)",
    default_args=default_args,
    schedule="0 6 * * *",  # Diário às 06:00 UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["bcb", "indicadores", "medalhao", "dbt", "sgs"],
    doc_md=__doc__,
) as dag:
    # ============================================================
    # Task: Início do pipeline (nível DAG)
    # ============================================================
    def inicio_pipeline(**context):
        """Registra início da execução da DAG no log."""
        run_id = fn_inicio_execucao(
            dag_id="dag_indicadores_bcb",
            task_id="inicio_pipeline",
            metadados={
                "data_ref": context["ds"],
                "run_type": "scheduled" if not context["dag_run"].conf else "manual",
            },
        )
        # Guarda run_id no XCom para tasks filhas
        context["ti"].xcom_push(key="dag_run_id", value=str(run_id))
        return str(run_id)

    inicio = PythonOperator(
        task_id="inicio_pipeline",
        python_callable=inicio_pipeline,
    )

    # ============================================================
    # Tasks: Extração por série (uma task por série)
    # ============================================================
    def extrair_serie(serie_id: int, **context):
        """Task genérica para extrair e carregar uma série."""
        # Recupera run_id da DAG
        dag_run_id = UUID(
            context["ti"].xcom_pull(key="dag_run_id", task_ids="inicio_pipeline")
        )

        # Registra início desta task
        task_run_id = fn_inicio_execucao(
            dag_id="dag_indicadores_bcb",
            task_id=f"extrair_serie_{serie_id}",
            metadados={"serie_id": serie_id, "parent_run_id": str(dag_run_id)},
        )
        context["ti"].xcom_push(key="run_id", value=str(task_run_id))

        # Encontra config da série
        serie = next(s for s in SERIES_CONFIG if s.serie_id == serie_id)

        # Extrai e carrega
        resultado = extract_and_load_serie(serie, task_run_id)

        # Push métricas para XCom
        context["ti"].xcom_push(key="linhas_lidas", value=resultado["linhas_lidas"])
        context["ti"].xcom_push(
            key="linhas_gravadas", value=resultado["linhas_gravadas"]
        )

        return resultado

    extract_tasks = []
    for serie in SERIES_CONFIG:
        task = PythonOperator(
            task_id=f"extrair_serie_{serie.serie_id}",
            python_callable=extrair_serie,
            op_kwargs={"serie_id": serie.serie_id},
        )
        extract_tasks.append(task)

    # ============================================================
    # Task: Carrega Bronze (consolidação - opcional, já feito nas tasks acima)
    # ============================================================
    def consolidar_bronze(**context):
        """Task de consolidação/log do Bronze."""
        dag_run_id = UUID(
            context["ti"].xcom_pull(key="dag_run_id", task_ids="inicio_pipeline")
        )

        task_run_id = fn_inicio_execucao(
            dag_id="dag_indicadores_bcb",
            task_id="consolidar_bronze",
            metadados={"parent_run_id": str(dag_run_id)},
        )
        context["ti"].xcom_push(key="run_id", value=str(task_run_id))

        # Apenas log - dados já foram carregados nas tasks de extração
        total_lidas = 0
        total_gravadas = 0
        for serie in SERIES_CONFIG:
            task_id = f"extrair_serie_{serie.serie_id}"
            total_lidas += (
                context["ti"].xcom_pull(key="linhas_lidas", task_ids=task_id) or 0
            )
            total_gravadas += (
                context["ti"].xcom_pull(key="linhas_gravadas", task_ids=task_id) or 0
            )

        context["ti"].xcom_push(key="linhas_lidas", value=total_lidas)
        context["ti"].xcom_push(key="linhas_gravadas", value=total_gravadas)

        return {"total_lidas": total_lidas, "total_gravadas": total_gravadas}

    consolidar_bronze_task = PythonOperator(
        task_id="consolidar_bronze",
        python_callable=consolidar_bronze,
    )

    # ============================================================
    # Tasks: dbt (Silver, Tests, Gold)
    # ============================================================
    def run_dbt_task(command: str, task_id: str, **context):
        """Wrapper genérico para rodar comandos dbt."""
        dag_run_id = UUID(
            context["ti"].xcom_pull(key="dag_run_id", task_ids="inicio_pipeline")
        )

        task_run_id = fn_inicio_execucao(
            dag_id="dag_indicadores_bcb",
            task_id=task_id,
            metadados={"parent_run_id": str(dag_run_id), "dbt_command": command},
        )
        context["ti"].xcom_push(key="run_id", value=str(task_run_id))

        # Passa run_id como variável para dbt (para macros de qualidade)
        import os

        os.environ["DBT_RUN_ID"] = str(task_run_id)

        resultado = run_dbt(command)

        if not resultado["success"]:
            raise Exception(f"dbt {command} falhou: {resultado['stderr']}")

        context["ti"].xcom_push(
            key="linhas_gravadas", value=0
        )  # dbt não retorna contagem fácil
        return resultado

    dbt_silver = PythonOperator(
        task_id="dbt_silver",
        python_callable=run_dbt_task,
        op_kwargs={"command": "run --select silver", "task_id": "dbt_silver"},
    )

    dbt_test = PythonOperator(
        task_id="dbt_test",
        python_callable=run_dbt_task,
        op_kwargs={"command": "test --select silver,gold", "task_id": "dbt_test"},
    )

    dbt_gold = PythonOperator(
        task_id="dbt_gold",
        python_callable=run_dbt_task,
        op_kwargs={"command": "run --select gold", "task_id": "dbt_gold"},
    )

    dbt_docs = PythonOperator(
        task_id="dbt_docs_generate",
        python_callable=run_dbt_task,
        op_kwargs={"command": "docs generate", "task_id": "dbt_docs_generate"},
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # ============================================================
    # Task: Fim do pipeline
    # ============================================================
    def fim_pipeline(**context):
        """Registra fim da execução da DAG."""
        dag_run_id = UUID(
            context["ti"].xcom_pull(key="dag_run_id", task_ids="inicio_pipeline")
        )

        # Agrega métricas de todas as tasks
        total_lidas = (
            context["ti"].xcom_pull(key="linhas_lidas", task_ids="consolidar_bronze")
            or 0
        )
        total_gravadas = (
            context["ti"].xcom_pull(key="linhas_gravadas", task_ids="consolidar_bronze")
            or 0
        )

        fn_fim_execucao(
            run_id=dag_run_id,
            status="success",
            linhas_lidas=total_lidas,
            linhas_gravadas=total_gravadas,
            metadados={"completed_at": datetime.utcnow().isoformat()},
        )
        return {
            "status": "success",
            "linhas_lidas": total_lidas,
            "linhas_gravadas": total_gravadas,
        }

    fim = PythonOperator(
        task_id="fim_pipeline",
        python_callable=fim_pipeline,
        trigger_rule=TriggerRule.ALL_DONE,  # Executa mesmo se upstream falhar
    )

    # ============================================================
    # Dependências
    # ============================================================
    (
        inicio
        >> extract_tasks
        >> consolidar_bronze_task
        >> dbt_silver
        >> dbt_test
        >> dbt_gold
        >> dbt_docs
        >> fim
    )
