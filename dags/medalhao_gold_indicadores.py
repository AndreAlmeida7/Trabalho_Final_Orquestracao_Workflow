"""
### Medalhão · Gold — indicadores prontos para consumo

Disparada pelo Asset `silver_observacoes` (a Silver só o emite quando alguma linha mudou).

**Tabelas:**
- `gold.indicadores_mensais`: Selic meta, Selic e CDI acumulados no mês, IPCA do mês e 12 meses,
  CDI 12 meses, juro real 12 meses (Fisher), dólar médio/fim do mês e variação;
- `gold.dolar_diario`: cotação, variação diária, médias móveis 21/63 pregões e volatilidade anualizada;
- `gold.vw_painel_atual`: a foto mais recente dos indicadores.

**Idempotência:** recálculo integral de cada tabela numa transação (DELETE + INSERT sob advisory lock).
O volume é pequeno e os indicadores de janela (12 meses, 63 pregões) dependem do histórico: um
incremental teria de recalcular a janela inteira de qualquer forma. Leitores nunca veem a tabela vazia (MVCC).
"""

from __future__ import annotations

import logging

from airflow.providers.common.sql.operators.sql import SQLTableCheckOperator
from airflow.sdk import TaskGroup, dag, task

from medalhao import db
from medalhao.assets import GOLD_INDICADORES, SILVER_OBSERVACOES
from medalhao.config import DW_CONN_ID, PRAZO_GOLD_MIN
from medalhao.padroes import DAG_CALLBACKS, DEFAULT_ARGS, START_DATE, prazo

log = logging.getLogger(__name__)

DAG_ID = "medalhao_gold_indicadores"

TABELAS_GOLD = {
    "indicadores_mensais": "gold_indicadores_mensais.sql",
    "dolar_diario": "gold_dolar_diario.sql",
}


def _recalcular(tabela: str, arquivo: str, run_id: str) -> int:
    with db.transacao(DW_CONN_ID) as cur:
        db.lock(cur, f"gold:{tabela}")
        cur.execute(f"DELETE FROM gold.{tabela}")
        cur.execute(db.sql(arquivo), (run_id,))
        return cur.rowcount


@dag(
    dag_id=DAG_ID,
    description="Silver -> Gold: indicadores mensais, dólar diário e painel atual",
    schedule=[SILVER_OBSERVACOES],
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    deadline=prazo(DAG_ID, PRAZO_GOLD_MIN),
    tags=["medalhao", "gold"],
    doc_md=__doc__,
    **DAG_CALLBACKS,
)
def medalhao_gold_indicadores():

    @task
    def preparar_schema() -> None:
        db.aplicar_ddl(DW_CONN_ID, "ops.sql")
        db.aplicar_ddl(DW_CONN_ID, "gold.sql")

    with TaskGroup("agregacao", tooltip="Recalcula cada tabela Gold em paralelo") as agregacao:

        @task(map_index_template="{{ tabela }}")
        def recalcular(tabela: str, **context) -> dict:
            context["tabela"] = tabela  # rótulo da task mapeada na UI
            linhas = _recalcular(tabela, TABELAS_GOLD[tabela], context["run_id"])
            log.info("gold.%s recalculada: %d linhas", tabela, linhas)
            return {"tabela": tabela, "linhas": linhas}

        resultados = recalcular.expand(tabela=list(TABELAS_GOLD))

    with TaskGroup("qualidade", tooltip="Faixas de plausibilidade dos indicadores") as qualidade:
        SQLTableCheckOperator(
            task_id="checar_indicadores_mensais",
            conn_id=DW_CONN_ID,
            table="gold.indicadores_mensais",
            checks={
                "tem_meses": {"check_statement": "COUNT(*) > 0"},
                "dias_uteis_validos": {"check_statement": "dias_uteis BETWEEN 0 AND 23"},
                "ipca_12m_plausivel": {"check_statement": "ipca_12m IS NULL OR abs(ipca_12m) < 50"},
                "juro_real_plausivel": {"check_statement": "juro_real_12m IS NULL OR abs(juro_real_12m) < 30"},
            },
            retries=0,
        )
        SQLTableCheckOperator(
            task_id="checar_dolar_diario",
            conn_id=DW_CONN_ID,
            table="gold.dolar_diario",
            checks={
                "tem_pregoes": {"check_statement": "COUNT(*) > 0"},
                "cotacao_positiva": {"check_statement": "cotacao > 0"},
                "volatilidade_plausivel": {
                    "check_statement": "volatilidade_21d_anual_pct IS NULL OR volatilidade_21d_anual_pct < 100"
                },
            },
            retries=0,
        )

    @task(outlets=[GOLD_INDICADORES])
    def publicar_gold(resultados, **context) -> dict:
        resumo = {r["tabela"]: r["linhas"] for r in resultados}
        with db.transacao(DW_CONN_ID) as cur:
            cur.execute("SELECT row_to_json(p) FROM gold.vw_painel_atual p")
            linha = cur.fetchone()
        resumo["painel_atual"] = linha[0] if linha else None
        log.info("Painel atual: %s", resumo["painel_atual"])
        context["outlet_events"][GOLD_INDICADORES].extra = {k: v for k, v in resumo.items() if k != "painel_atual"}
        db.registrar_auditoria(DW_CONN_ID, "gold", DAG_ID, context["run_id"], resumo)
        return resumo

    preparar_schema() >> agregacao >> qualidade >> publicar_gold(resultados)


medalhao_gold_indicadores()
