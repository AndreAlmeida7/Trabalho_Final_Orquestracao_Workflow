"""
### Medalhão · Silver — limpeza, tipagem e deduplicação no Postgres

Disparada pelo Asset `bronze_sgs` (sem cron). Lê do MinIO os objetos da Bronze **ainda não
consumidos** e grava `silver.observacao` (1 linha por série por data).

**Fluxo:** `preparacao` (DDL + catálogo) → `transformacao.listar_pendentes` →
`transformacao.processar_serie` (1 task por série) → `transformacao.consolidar` →
`qualidade` (checks SQL) → `publicar_silver` (emite `silver_observacoes` → dispara a Gold).

**Idempotência (CDC por objeto):** `silver.controle_bronze` guarda chave + ETag de cada objeto
já aplicado; só entra o que é novo ou mudou. O merge usa a PK `(codigo_serie, data_ref)` e só
toca a linha quando o valor muda (revisão do BCB, com `valor_anterior` preservado).
Se nada mudou, `publicar_silver` é pulada e a Gold **não** é recalculada à toa.

**Qualidade:** registro inválido vai para a quarentena (`silver.observacao_rejeitada`) com o motivo;
se a rejeição de um objeto passar da tolerância (20%), a task falha sem retry: contrato da fonte mudou.
"""

from __future__ import annotations

import logging

from airflow.providers.common.sql.operators.sql import SQLColumnCheckOperator, SQLTableCheckOperator
from airflow.sdk import Param, TaskGroup, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

from medalhao import bronze, db, silver
from medalhao.assets import BRONZE_SGS, SILVER_OBSERVACOES
from medalhao.config import (
    DW_CONN_ID,
    PRAZO_SILVER_MIN,
    S3_CONN_ID,
    SERIES,
    SERIES_POR_CODIGO,
    TOLERANCIA_REJEITADOS,
)
from medalhao.padroes import DAG_CALLBACKS, DEFAULT_ARGS, START_DATE, prazo

log = logging.getLogger(__name__)

DAG_ID = "medalhao_silver_sgs"


@dag(
    dag_id=DAG_ID,
    description="Bronze (MinIO) -> Silver (Postgres): tipagem, dedup, quarentena e merge idempotente",
    schedule=[BRONZE_SGS],  # data-aware: roda quando a Bronze publica
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    deadline=prazo(DAG_ID, PRAZO_SILVER_MIN),
    params={
        "reprocessar_tudo": Param(
            False, type="boolean",
            description="Ignora o controle e reaplica todos os objetos da Bronze (teste de idempotência)",
        ),
    },
    tags=["medalhao", "silver"],
    doc_md=__doc__,
    **DAG_CALLBACKS,
)
def medalhao_silver_sgs():

    with TaskGroup("preparacao", tooltip="DDL idempotente e catálogo de séries") as preparacao:

        @task
        def preparar_schema() -> None:
            db.aplicar_ddl(DW_CONN_ID, "ops.sql")
            db.aplicar_ddl(DW_CONN_ID, "silver.sql")

        @task
        def sincronizar_catalogo() -> int:
            with db.transacao(DW_CONN_ID) as cur:
                cur.executemany(
                    """
                    INSERT INTO silver.serie (codigo, slug, nome, unidade, periodicidade)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (codigo) DO UPDATE SET
                        slug = EXCLUDED.slug, nome = EXCLUDED.nome, unidade = EXCLUDED.unidade,
                        periodicidade = EXCLUDED.periodicidade, _atualizado_em = now()
                    """,
                    [(s.codigo, s.slug, s.nome, s.unidade, s.periodicidade) for s in SERIES],
                )
            return len(SERIES)

        preparar_schema() >> sincronizar_catalogo()

    with TaskGroup("transformacao", tooltip="CDC por objeto da Bronze, fan-out por série") as transformacao:

        @task
        def listar_pendentes(**context) -> list[dict]:
            """Objetos da Bronze novos ou alterados (ETag diferente), agrupados por série."""
            eventos = context.get("triggering_asset_events") or {}
            try:
                for evento in eventos[BRONZE_SGS]:
                    log.info("Disparada por evento da Bronze: %s", getattr(evento, "extra", None))
            except KeyError:
                log.info("Run sem evento da Bronze (trigger manual)")

            with db.transacao(DW_CONN_ID) as cur:
                cur.execute("SELECT chave, etag FROM silver.controle_bronze")
                processados = dict(cur.fetchall())

            reprocessar = bool(context["params"]["reprocessar_tudo"])
            lotes: dict[int, list[dict]] = {}
            for obj in bronze.listar_objetos(S3_CONN_ID):  # já vem em ordem cronológica de extração
                if obj.codigo not in SERIES_POR_CODIGO:
                    continue
                if not reprocessar and processados.get(obj.chave) == obj.etag:
                    continue
                lotes.setdefault(obj.codigo, []).append(
                    {"chave": obj.chave, "etag": obj.etag, "dt": obj.dt.isoformat()}
                )
            log.info(
                "Pendentes: %s", {c: len(objs) for c, objs in lotes.items()} or "nenhum objeto novo"
            )
            return [{"codigo": c, "objetos": objs} for c, objs in sorted(lotes.items())]

        @task(map_index_template="{{ serie_rotulo }}")
        def processar_serie(lote: dict) -> dict:
            """Lê, transforma e mescla todos os objetos pendentes de UMA série numa transação."""
            context = get_current_context()
            serie = SERIES_POR_CODIGO[lote["codigo"]]
            context["serie_rotulo"] = f"{serie.codigo} · {serie.slug}"

            # 1) Transforma tudo antes de escrever: se algum objeto quebrar o contrato, nada é gravado.
            lotes = []
            for objeto in lote["objetos"]:
                envelope = bronze.ler(S3_CONN_ID, objeto["chave"])
                res = silver.transformar(serie, envelope.get("registros", []))
                log.info(
                    "%s: %d registros | %d válidos | %d rejeitados | %d duplicados",
                    objeto["chave"], res.total, len(res.validas), len(res.rejeitadas), res.duplicadas,
                )
                if res.taxa_rejeicao > TOLERANCIA_REJEITADOS:
                    raise AirflowFailException(
                        f"{objeto['chave']}: {len(res.rejeitadas)}/{res.total} rejeitados "
                        f"(tolerância {TOLERANCIA_REJEITADOS:.0%}). Contrato da fonte mudou?"
                    )
                lotes.append((objeto, res))

            # 2) Escreve numa transação só, serializada por série (runs concorrentes não se atropelam).
            with db.transacao(DW_CONN_ID) as cur:
                db.lock(cur, f"silver:{serie.codigo}")
                resultado = silver.carregar_serie(cur, serie.codigo, lotes, context["run_id"])
            resultado["rejeitados"] = sum(len(r.rejeitadas) for _, r in lotes)
            log.info("Resultado série %s: %s", serie.codigo, resultado)
            return resultado

        # none_failed: roda mesmo quando não há pendentes (fan-out vazio), para auditar o "nada mudou".
        @task(trigger_rule="none_failed")
        def consolidar(resultados) -> dict:
            resultados = list(resultados)
            return {
                "series": len(resultados),
                "objetos": sum(r["objetos"] for r in resultados),
                "inseridos": sum(r["inseridos"] for r in resultados),
                "atualizados": sum(r["atualizados"] for r in resultados),
                "rejeitados": sum(r["rejeitados"] for r in resultados),
                "por_serie": {r["codigo"]: {k: r[k] for k in ("inseridos", "atualizados", "rejeitados")} for r in resultados},
            }

        pendentes = listar_pendentes()
        resumo = consolidar(processar_serie.expand(lote=pendentes))

    with TaskGroup("qualidade", tooltip="Quality gate: Gold só roda se a Silver estiver consistente") as qualidade:
        colunas = SQLColumnCheckOperator(
            task_id="checar_colunas_observacao",
            conn_id=DW_CONN_ID,
            table="silver.observacao",
            column_mapping={
                "valor": {"null_check": {"equal_to": 0}},
                "codigo_serie": {"null_check": {"equal_to": 0}, "distinct_check": {"geq_to": 1}},
            },
            retries=0,
        )
        tabela = SQLTableCheckOperator(
            task_id="checar_tabela_observacao",
            conn_id=DW_CONN_ID,
            table="silver.observacao",
            checks={
                "tem_dados": {"check_statement": "COUNT(*) > 0"},
                "data_nao_nula": {"check_statement": "data_ref IS NOT NULL"},
            },
            retries=0,
        )
        rejeicao = SQLTableCheckOperator(
            task_id="checar_taxa_rejeicao",
            conn_id=DW_CONN_ID,
            table="silver.controle_bronze",
            checks={"rejeicao_tolerada": {"check_statement": f"rejeitados <= registros * {TOLERANCIA_REJEITADOS}"}},
            retries=0,
        )

    @task(outlets=[SILVER_OBSERVACOES])
    def publicar_silver(resumo: dict, **context) -> dict:
        db.registrar_auditoria(DW_CONN_ID, "silver", DAG_ID, context["run_id"], resumo)
        if resumo["inseridos"] + resumo["atualizados"] == 0:
            # Task pulada não emite o Asset → a Gold não é disparada sem necessidade.
            raise AirflowSkipException("Nenhuma linha nova ou alterada na Silver; Gold não será disparada.")
        context["outlet_events"][SILVER_OBSERVACOES].extra = {
            "inseridos": resumo["inseridos"], "atualizados": resumo["atualizados"]
        }
        return resumo

    preparacao >> pendentes
    resumo >> qualidade
    qualidade >> publicar_silver(resumo)


medalhao_silver_sgs()
