"""
Testes básicos para validação do projeto.
"""

import sys
from pathlib import Path

import pytest


def test_dag_import():
    """Testa se a DAG importa sem erros."""
    sys.path.insert(0, str(Path(__file__).parent.parent / "airflow"))
    sys.path.insert(0, str(Path(__file__).parent.parent / "airflow" / "plugins"))

    from dags.dag_indicadores_bcb import dag

    assert dag.dag_id == "dag_indicadores_bcb"
    assert len(dag.tasks) > 0

    task_ids = [t.task_id for t in dag.tasks]
    expected_tasks = [
        "inicio_pipeline",
        "extrair_serie_1",
        "extrair_serie_432",
        "extrair_serie_433",
        "consolidar_bronze",
        "dbt_silver",
        "dbt_test",
        "dbt_gold",
        "dbt_docs_generate",
        "fim_pipeline",
    ]

    for expected in expected_tasks:
        assert expected in task_ids, f"Task {expected} não encontrada"


def test_sql_files_exist():
    """Verifica se arquivos SQL essenciais existem."""
    sql_dir = Path(__file__).parent.parent / "sql"
    required = [
        "01_schemas_roles.sql",
        "02_ops_log.sql",
        "03_bronze.sql",
    ]
    for f in required:
        assert (sql_dir / f).exists(), f"Arquivo {f} não encontrado"


def test_dbt_project_structure():
    """Valida estrutura básica do projeto dbt."""
    dbt_dir = Path(__file__).parent.parent / "dbt"

    assert (dbt_dir / "dbt_project.yml").exists()
    assert (dbt_dir / "profiles.yml").exists()
    assert (dbt_dir / "models" / "silver" / "sgs_tipado.sql").exists()
    assert (dbt_dir / "models" / "gold" / "dim_serie.sql").exists()
    assert (dbt_dir / "models" / "gold" / "dim_data.sql").exists()
    assert (dbt_dir / "models" / "gold" / "fct_indicador.sql").exists()
    assert (dbt_dir / "models" / "gold" / "mart_variacao.sql").exists()
    assert (dbt_dir / "seeds" / "series_config.csv").exists()
    assert (dbt_dir / "tests" / "test_freshness.sql").exists()
    assert (dbt_dir / "tests" / "test_valor_range.sql").exists()


def test_workflows_exist():
    """Verifica workflows do GitHub Actions."""
    wf_dir = Path(__file__).parent.parent / ".github" / "workflows"
    required = ["ci.yml", "pages.yml", "docker.yml"]
    for f in required:
        assert (wf_dir / f).exists(), f"Workflow {f} não encontrado"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
