"""
### Medalhão · Bronze — ingestão bruta do SGS/BCB no MinIO

Coleta as séries do catálogo (`medalhao/config.py`) na API SGS do Banco Central e grava o
payload **bruto e sem transformação** no MinIO (`s3://medalhao-bronze/sgs/...`).

**Fluxo:** `preparar_auditoria` → `extracao.selecionar_series` → `extracao.extrair_serie` (1 task por série,
pool `bcb_api`) → `publicar_bronze` (emite o Asset `bronze_sgs`, que dispara a DAG Silver).

**Janela de extração (por série):**
- *historica*: primeira coleta da série → desde `INICIO_HISTORICO`, em blocos de 5 anos (limite da API: 10);
- *incremental*: marca d'água (maior data já extraída) menos o lookback da série até a data de referência;
- *manual*: `data_inicio`/`data_fim` informados no trigger.

**Idempotência:** a chave do objeto é determinística por (série, data de referência, janela);
reexecutar a run sobrescreve o mesmo objeto (o bucket guarda as versões anteriores).

**Resiliência:** retry com backoff exponencial + `retry_policy` (API instável → retry; contrato inválido → falha
direto) + callbacks de retry/falha + Deadline Alert. Use `falhas_simuladas` para ver o retry acontecer.
"""

from __future__ import annotations

import logging

from datetime import timedelta

from airflow.sdk import Param, TaskGroup, dag, task

from medalhao import callbacks, db
from medalhao.assets import BRONZE_SGS
from medalhao.config import DW_CONN_ID, POOL_BCB, PRAZO_BRONZE_MIN, SERIES, SERIES_POR_CODIGO
from medalhao.operators import BcbSgsToS3Operator
from medalhao.padroes import DAG_CALLBACKS, DEFAULT_ARGS, START_DATE, prazo
from medalhao.resiliencia import POLITICA_API_SGS

log = logging.getLogger(__name__)

DAG_ID = "medalhao_bronze_sgs"


@dag(
    dag_id=DAG_ID,
    description="SGS/BCB -> MinIO (Bronze): payload bruto, janela incremental com marca d'água",
    schedule="30 8 * * 1-5",  # dias úteis 08:30 (SP): CDI/Selic/dólar do dia anterior já publicados
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,  # duas runs gravando a mesma partição ao mesmo tempo não faz sentido
    default_args=DEFAULT_ARGS,
    deadline=prazo(DAG_ID, PRAZO_BRONZE_MIN),
    params={
        "series": Param(
            [s.codigo for s in SERIES],
            type="array",
            items={"type": "integer"},
            description="Códigos SGS a coletar (padrão: catálogo inteiro)",
        ),
        "data_inicio": Param(
            None, type=["null", "string"], format="date",
            description="Reprocesso manual: início da janela (AAAA-MM-DD). Vazio = automático",
        ),
        "data_fim": Param(
            None, type=["null", "string"], format="date",
            description="Reprocesso manual: fim da janela (AAAA-MM-DD). Vazio = data de referência",
        ),
        "falhas_simuladas": Param(
            0, type="integer", minimum=0, maximum=4,
            description="Demo de resiliência: nº de tentativas que falham de propósito em cada série",
        ),
    },
    tags=["medalhao", "bronze", "bcb", "sgs"],
    doc_md=__doc__,
    **DAG_CALLBACKS,
)
def medalhao_bronze_sgs():

    @task
    def preparar_auditoria() -> None:
        """DDL idempotente do schema de auditoria (ops)."""
        db.aplicar_ddl(DW_CONN_ID, "ops.sql")

    with TaskGroup("extracao", tooltip="Fan-out: uma extração por série do catálogo"):

        @task
        def selecionar_series(**context) -> list[int]:
            codigos = [int(c) for c in context["params"]["series"]]
            desconhecidas = sorted(set(codigos) - SERIES_POR_CODIGO.keys())
            if desconhecidas:
                from airflow.sdk.exceptions import AirflowFailException

                raise AirflowFailException(f"Séries fora do catálogo: {desconhecidas}")
            return sorted(set(codigos))

        extracoes = BcbSgsToS3Operator.partial(
            task_id="extrair_serie",
            pool=POOL_BCB,
            retries=4,
            retry_delay=timedelta(seconds=20),
            retry_exponential_backoff=2.0,  # 20 s, 40 s, 80 s, 160 s
            max_retry_delay=timedelta(minutes=5),
            execution_timeout=timedelta(minutes=10),
            retry_policy=POLITICA_API_SGS,
            on_success_callback=callbacks.ao_sucesso,
            map_index_template="{{ serie_rotulo }}",
            data_inicio="{{ params.data_inicio or '' }}",
            data_fim="{{ params.data_fim or '' }}",
            falhas_simuladas="{{ params.falhas_simuladas }}",
        ).expand(serie_codigo=selecionar_series())

    @task(outlets=[BRONZE_SGS])
    def publicar_bronze(resumos, **context) -> dict:
        """Fan-in: consolida o que foi gravado, emite o Asset e registra a auditoria."""
        resumos = sorted(list(resumos), key=lambda r: r["codigo"])
        for r in resumos:
            log.info(
                "série %(codigo)s: %(registros)s registros | modo=%(modo)s | %(inicio)s..%(fim)s | %(chave)s", r
            )
        resumo = {
            "series": len(resumos),
            "registros": sum(r["registros"] for r in resumos),
            "objetos": [r["chave"] for r in resumos],
        }
        # Metadados do evento: aparecem na UI (Assets) e chegam à DAG Silver.
        context["outlet_events"][BRONZE_SGS].extra = {"series": resumo["series"], "registros": resumo["registros"]}
        db.registrar_auditoria(DW_CONN_ID, "bronze", DAG_ID, context["run_id"], resumo)
        return resumo

    preparar_auditoria() >> extracoes
    publicar_bronze(extracoes.output)


medalhao_bronze_sgs()
