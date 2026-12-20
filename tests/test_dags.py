"""Integridade das DAGs: carregam sem erro e respeitam os requisitos do trabalho."""

from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

from medalhao.assets import BRONZE_SGS, GOLD_INDICADORES, SILVER_OBSERVACOES  # noqa: E402
from medalhao.resiliencia import POLITICA_API_SGS  # noqa: E402
from medalhao.sgs_client import SGSIndisponivel, SGSRequisicaoInvalida  # noqa: E402

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
ESPERADAS = {"medalhao_bronze_sgs", "medalhao_silver_sgs", "medalhao_gold_indicadores"}


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_DIR))


def test_sem_erros_de_import(dagbag):
    assert dagbag.import_errors == {}


def test_todas_as_dags_presentes(dagbag):
    assert ESPERADAS <= set(dagbag.dag_ids)


@pytest.mark.parametrize("dag_id", sorted(ESPERADAS))
def test_padroes_de_resiliencia_e_observabilidade(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert "medalhao" in dag.tags
    assert dag.doc_md
    assert dag.deadline, "Deadline Alert (substituto do SLA) configurado"
    assert dag.on_failure_callback
    for t in dag.tasks:
        if t.task_type.startswith("SQL"):
            continue  # checks de qualidade não retentam: dado ruim não melhora com retry
        assert t.retries >= 2, f"{t.task_id} sem retry"
        assert t.on_failure_callback, f"{t.task_id} sem callback de falha"


def test_encadeamento_por_assets(dagbag):
    bronze = dagbag.get_dag("medalhao_bronze_sgs")
    silver = dagbag.get_dag("medalhao_silver_sgs")
    gold = dagbag.get_dag("medalhao_gold_indicadores")

    assert BRONZE_SGS in bronze.get_task("publicar_bronze").outlets
    assert SILVER_OBSERVACOES in silver.get_task("publicar_silver").outlets
    assert GOLD_INDICADORES in gold.get_task("publicar_gold").outlets
    assert "bronze_sgs" in str(silver.timetable.asset_condition)
    assert "silver_observacoes" in str(gold.timetable.asset_condition)


def test_extracao_usa_pool_e_politica_de_retry(dagbag):
    t = dagbag.get_dag("medalhao_bronze_sgs").get_task("extracao.extrair_serie")
    assert t.pool == "bcb_api"
    assert t.retry_policy is not None


def test_politica_distingue_erro_transitorio_de_definitivo():
    assert POLITICA_API_SGS.evaluate(SGSIndisponivel("503"), 1, 5).action.value == "retry"
    assert POLITICA_API_SGS.evaluate(SGSRequisicaoInvalida("400"), 1, 5).action.value == "fail"
    assert POLITICA_API_SGS.evaluate(KeyError("x"), 1, 5).action.value == "default"
