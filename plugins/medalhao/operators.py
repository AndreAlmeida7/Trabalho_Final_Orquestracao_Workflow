"""Operador customizado da Bronze: extrai uma série do SGS e grava o payload bruto no MinIO."""

from __future__ import annotations

from datetime import date
from typing import Any

from airflow.sdk import BaseOperator, Variable

from medalhao import bronze
from medalhao.config import (
    S3_CONN_ID,
    SERIES_POR_CODIGO,
    SGS_BASE_URL_PADRAO,
    TZ,
    VAR_SGS_BASE_URL,
)
from medalhao.sgs_client import SGSIndisponivel, buscar_serie


def data_referencia(context) -> date:
    """Data de referência da run no fuso de SP (logical date; em run manual sem ela, run_after)."""
    import pendulum

    logical = context.get("logical_date") or context["dag_run"].run_after
    return pendulum.instance(logical).in_timezone(TZ).date()


def _data_opcional(valor: Any) -> date | None:
    if valor in (None, "", "None"):
        return None
    return valor if isinstance(valor, date) else date.fromisoformat(str(valor))


class BcbSgsToS3Operator(BaseOperator):
    """Extrai uma série do SGS (janela incremental com marca d'água) e grava na Bronze.

    Pensado para ``.partial(...).expand(serie_codigo=[...])``: uma task mapeada por série.

    :param serie_codigo: código da série no SGS (precisa estar no catálogo ``config.SERIES``).
    :param data_inicio: início manual da janela (AAAA-MM-DD, templated). Vazio = automático.
    :param data_fim: fim manual da janela (AAAA-MM-DD, templated). Vazio = data de referência.
    :param falhas_simuladas: quantas tentativas devem falhar de propósito (demo de retry).
    :param s3_conn_id: connection do MinIO.
    """

    template_fields = ("data_inicio", "data_fim", "falhas_simuladas")
    ui_color = "#cd7f32"  # bronze

    def __init__(
        self,
        *,
        serie_codigo: int,
        data_inicio: str | None = None,
        data_fim: str | None = None,
        falhas_simuladas: int | str = 0,
        s3_conn_id: str = S3_CONN_ID,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.serie_codigo = serie_codigo
        self.data_inicio = data_inicio
        self.data_fim = data_fim
        self.falhas_simuladas = falhas_simuladas
        self.s3_conn_id = s3_conn_id

    def execute(self, context) -> dict:
        serie = SERIES_POR_CODIGO.get(int(self.serie_codigo))
        if serie is None:
            raise ValueError(f"Série {self.serie_codigo} fora do catálogo (config.SERIES)")
        context["serie_rotulo"] = f"{serie.codigo} · {serie.slug}"  # rótulo da task mapeada na UI

        tentativa = context["ti"].try_number
        if tentativa <= int(self.falhas_simuladas or 0):
            raise SGSIndisponivel(f"Falha SIMULADA na tentativa {tentativa} (param falhas_simuladas)")

        ref = data_referencia(context)
        marca = bronze.marca_dagua(self.s3_conn_id, serie.codigo, ref)
        inicio, fim, modo = bronze.planejar_janela(
            serie, ref, marca, _data_opcional(self.data_inicio), _data_opcional(self.data_fim)
        )
        self.log.info(
            "Série %s (%s): modo=%s janela=%s..%s marca_dagua=%s", serie.codigo, serie.nome, modo, inicio, fim, marca
        )

        base_url = Variable.get(VAR_SGS_BASE_URL, default=SGS_BASE_URL_PADRAO)
        registros = buscar_serie(base_url, serie.codigo, inicio, fim)
        if modo == "historica" and not registros:
            # Carga histórica vazia não é "sem novidade", é série/URL errada.
            from airflow.sdk.exceptions import AirflowFailException

            raise AirflowFailException(f"Carga histórica da série {serie.codigo} voltou vazia")

        chave = bronze.chave_objeto(serie.codigo, ref, inicio, fim)
        envelope = bronze.montar_envelope(serie, inicio, fim, modo, registros, context["run_id"], base_url)
        bronze.gravar(self.s3_conn_id, chave, envelope)
        self.log.info("Gravado s3://%s/%s (%d registros)", bronze.BRONZE_BUCKET, chave, len(registros))

        # XCom pequeno: só metadados (os dados ficam no MinIO).
        return {
            "codigo": serie.codigo,
            "chave": chave,
            "modo": modo,
            "inicio": inicio.isoformat(),
            "fim": fim.isoformat(),
            "registros": len(registros),
            "sha256": envelope["sha256_registros"],
        }
