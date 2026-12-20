"""Padrões compartilhados pelas três DAGs (default_args, prazo e callbacks de DAG)."""

from datetime import timedelta

import pendulum
from airflow.sdk import AsyncCallback, DeadlineAlert, DeadlineReference

from medalhao import callbacks
from medalhao.config import TZ

START_DATE = pendulum.datetime(2026, 12, 1, tz=TZ)

DEFAULT_ARGS = {
    "owner": "dados-medalhao",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": 2.0,  # Airflow 3: multiplicador (1 min, 2 min, 4 min...)
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=15),
    "on_retry_callback": callbacks.ao_retentar,
    "on_failure_callback": callbacks.ao_falhar,  # qualquer task que falhar de vez dispara alerta
}

DAG_CALLBACKS = {
    "on_success_callback": callbacks.dag_sucesso,
    "on_failure_callback": callbacks.dag_falhou,
}


def prazo(dag_id: str, minutos: int) -> DeadlineAlert:
    """Deadline Alert (substituto do SLA, que saiu no Airflow 3): avisa se a run passar do prazo.

    A referência é o momento em que a run entrou na fila, então vale para runs agendadas,
    manuais e disparadas por Asset.
    """
    return DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(minutes=minutos),
        callback=AsyncCallback(callbacks.prazo_estourado, kwargs={"dag_id": dag_id, "prazo_min": minutos}),
        name=f"prazo_{dag_id}",
    )
