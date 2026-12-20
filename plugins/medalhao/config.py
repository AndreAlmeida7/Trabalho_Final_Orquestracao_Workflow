"""Configuração central do pipeline. Mudou ambiente? Mude aqui ou pela variável de ambiente."""

from __future__ import annotations

import os
from dataclasses import asdict, dataclass
from datetime import date

TZ = "America/Sao_Paulo"

# --------------------------------------------------------------------------- Airflow
DW_CONN_ID = "dw_medalhao"  # AIRFLOW_CONN_DW_MEDALHAO no compose
S3_CONN_ID = "minio_s3"  # AIRFLOW_CONN_MINIO_S3 no compose
POOL_BCB = "bcb_api"  # criado no airflow-init; limita chamadas simultâneas à API do BCB
VAR_SGS_BASE_URL = "sgs_base_url"  # AIRFLOW_VAR_SGS_BASE_URL no compose
SGS_BASE_URL_PADRAO = "https://api.bcb.gov.br/dados/serie"

# --------------------------------------------------------------------------- Armazenamento
BRONZE_BUCKET = os.getenv("BRONZE_BUCKET", "medalhao-bronze")
BRONZE_PREFIXO = "sgs"

# --------------------------------------------------------------------------- Regras de qualidade
# Fração máxima de registros rejeitados por objeto da Bronze. Acima disso o contrato da fonte
# mudou: a Silver falha sem retry (retentar não conserta schema quebrado).
TOLERANCIA_REJEITADOS = float(os.getenv("TOLERANCIA_REJEITADOS", "0.2"))

# --------------------------------------------------------------------------- Prazos (Deadline Alerts)
PRAZO_BRONZE_MIN = int(os.getenv("PRAZO_BRONZE_MIN", "20"))
PRAZO_SILVER_MIN = int(os.getenv("PRAZO_SILVER_MIN", "15"))
PRAZO_GOLD_MIN = int(os.getenv("PRAZO_GOLD_MIN", "10"))


@dataclass(frozen=True)
class Serie:
    """Série temporal do SGS consumida pelo pipeline."""

    codigo: int
    slug: str
    nome: str
    unidade: str
    periodicidade: str  # "diaria" | "mensal"
    janela_incremental_dias: int  # lookback de cada execução incremental (captura revisões e atrasos)
    inicio_historico: date  # início da carga histórica automática
    valor_min: float  # faixa de sanidade aplicada na Silver
    valor_max: float

    def as_dict(self) -> dict:
        d = asdict(self)
        d["inicio_historico"] = self.inicio_historico.isoformat()
        return d


INICIO_HISTORICO = date.fromisoformat(os.getenv("INICIO_HISTORICO", "2016-01-01"))

# Catálogo de séries. Para incluir uma série nova basta adicionar aqui: o fan-out da Bronze
# e da Silver é derivado desta lista (Dynamic Task Mapping), sem mudar as DAGs.
SERIES: tuple[Serie, ...] = (
    Serie(432, "selic_meta", "Meta Selic definida pelo Copom", "% a.a.", "diaria", 15, INICIO_HISTORICO, 0, 50),
    Serie(11, "selic_diaria", "Taxa Selic diária", "% a.d.", "diaria", 15, INICIO_HISTORICO, 0, 1),
    Serie(12, "cdi_diario", "Taxa CDI diária", "% a.d.", "diaria", 15, INICIO_HISTORICO, 0, 1),
    Serie(1, "dolar_venda", "Dólar comercial (venda)", "R$/US$", "diaria", 15, INICIO_HISTORICO, 0.5, 20),
    # IPCA de um mês é publicado ~10 dias depois do fim do mês e datado no dia 1: lookback maior.
    Serie(433, "ipca_mensal", "IPCA variação mensal", "% a.m.", "mensal", 100, INICIO_HISTORICO, -5, 10),
)

SERIES_POR_CODIGO: dict[int, Serie] = {s.codigo: s for s in SERIES}
