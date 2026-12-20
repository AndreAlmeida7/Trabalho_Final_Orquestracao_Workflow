"""Camada Bronze: layout dos objetos no MinIO, planejamento da janela e leitura/escrita.

Layout: ``s3://<bucket>/sgs/serie=<codigo>/dt=<AAAA-MM-DD>/<inicio>_<fim>.json``

- ``dt`` é a data de referência da execução (logical date no fuso de SP).
- ``<inicio>_<fim>`` é a janela consultada na API.

A chave é determinística por (série, data de referência, janela) e a janela é determinística
por execução (ver ``planejar_janela``). Reexecutar a mesma run sobrescreve o mesmo objeto —
não cria um segundo. O bucket tem versionamento ligado, então a versão anterior continua
auditável no MinIO.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

from medalhao.config import BRONZE_BUCKET, BRONZE_PREFIXO, Serie

_RE_CHAVE = re.compile(
    rf"^{BRONZE_PREFIXO}/serie=(?P<codigo>\d+)/dt=(?P<dt>\d{{4}}-\d{{2}}-\d{{2}})/"
    r"(?P<inicio>\d{4}-\d{2}-\d{2})_(?P<fim>\d{4}-\d{2}-\d{2})\.json$"
)


@dataclass(frozen=True)
class ObjetoBronze:
    chave: str
    etag: str
    codigo: int
    dt: date
    inicio: date
    fim: date
    modificado_em: datetime

    @property
    def ordem(self) -> tuple:
        # Ordem de aplicação na Silver: extração mais recente vence.
        return (self.dt, self.modificado_em, self.fim, self.chave)


def chave_objeto(codigo: int, ref: date, inicio: date, fim: date) -> str:
    return f"{BRONZE_PREFIXO}/serie={codigo}/dt={ref.isoformat()}/{inicio.isoformat()}_{fim.isoformat()}.json"


def parse_chave(chave: str) -> dict | None:
    m = _RE_CHAVE.match(chave)
    if not m:
        return None
    return {
        "codigo": int(m["codigo"]),
        "dt": date.fromisoformat(m["dt"]),
        "inicio": date.fromisoformat(m["inicio"]),
        "fim": date.fromisoformat(m["fim"]),
    }


def planejar_janela(
    serie: Serie,
    ref: date,
    marca_dagua: date | None,
    data_inicio: date | None = None,
    data_fim: date | None = None,
) -> tuple[date, date, str]:
    """Decide a janela de extração. Determinística para uma mesma run (garante idempotência).

    ``marca_dagua`` é o maior ``fim`` já extraído em partições com ``dt`` ANTERIOR a ``ref``
    (``None`` se a série nunca foi coletada). Olhar só partições anteriores faz a reexecução
    da mesma run tomar exatamente a mesma decisão.

    - ``manual``: datas informadas nos params da run (reprocesso de período específico);
    - ``historica``: série nunca coletada → desde ``inicio_historico``;
    - ``incremental``: ``marca_dagua - janela_incremental_dias`` até ``ref``. O lookback pega
      revisões e publicações atrasadas; partir da marca d'água (e não de ``ref``) cobre o buraco
      se o pipeline ficar dias sem rodar.
    """
    if data_inicio:
        fim = data_fim or ref
        if data_inicio > fim:
            raise ValueError(f"data_inicio ({data_inicio}) maior que data_fim ({fim})")
        return data_inicio, fim, "manual"
    if marca_dagua is None:
        return min(serie.inicio_historico, ref), ref, "historica"
    inicio = min(marca_dagua, ref) - timedelta(days=serie.janela_incremental_dias)
    return inicio, ref, "incremental"


def montar_envelope(
    serie: Serie, inicio: date, fim: date, modo: str, registros: list[dict], run_id: str, url_base: str
) -> dict:
    corpo = json.dumps(registros, sort_keys=True, ensure_ascii=False)
    return {
        "fonte": "BCB/SGS",
        "url_base": url_base,
        "serie": serie.as_dict(),
        "janela": {"inicio": inicio.isoformat(), "fim": fim.isoformat(), "modo": modo},
        "extraido_em": datetime.now(timezone.utc).isoformat(),
        "run_id": run_id,
        "qtd_registros": len(registros),
        "sha256_registros": hashlib.sha256(corpo.encode("utf-8")).hexdigest(),
        "registros": registros,
    }


# --------------------------------------------------------------------------- S3 (MinIO)
def _hook(conn_id: str):
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(aws_conn_id=conn_id)


def listar_objetos(conn_id: str, codigo: int | None = None) -> list[ObjetoBronze]:
    prefixo = f"{BRONZE_PREFIXO}/" if codigo is None else f"{BRONZE_PREFIXO}/serie={codigo}/"
    cliente = _hook(conn_id).get_conn()
    objetos: list[ObjetoBronze] = []
    for pagina in cliente.get_paginator("list_objects_v2").paginate(Bucket=BRONZE_BUCKET, Prefix=prefixo):
        for item in pagina.get("Contents", []):
            meta = parse_chave(item["Key"])
            if meta is None:
                continue  # arquivo fora do layout (ignorado, não quebra o pipeline)
            objetos.append(
                ObjetoBronze(
                    chave=item["Key"],
                    etag=item["ETag"].strip('"'),
                    modificado_em=item["LastModified"],
                    **meta,
                )
            )
    return sorted(objetos, key=lambda o: o.ordem)


def marca_dagua(conn_id: str, codigo: int, ref: date) -> date | None:
    """Maior data já extraída para a série em partições anteriores a ``ref``."""
    fins = [o.fim for o in listar_objetos(conn_id, codigo) if o.dt < ref]
    return max(fins) if fins else None


def gravar(conn_id: str, chave: str, envelope: dict) -> None:
    _hook(conn_id).load_string(
        json.dumps(envelope, ensure_ascii=False),
        key=chave,
        bucket_name=BRONZE_BUCKET,
        replace=True,
    )


def ler(conn_id: str, chave: str) -> dict:
    return json.loads(_hook(conn_id).read_key(key=chave, bucket_name=BRONZE_BUCKET))
