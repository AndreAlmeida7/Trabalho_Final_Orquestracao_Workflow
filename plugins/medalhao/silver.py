"""Camada Silver: limpeza, tipagem, deduplicação e merge idempotente no Postgres.

A transformação (``transformar``) é pura e testável sem banco. A carga (``carregar_serie``)
consolida, numa única transação por série, todos os objetos pendentes da Bronze em ordem
cronológica de extração — a extração mais recente vence quando o BCB revisa um valor.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

from medalhao.config import Serie

log = logging.getLogger(__name__)


@dataclass
class ResultadoTransformacao:
    validas: dict[date, Decimal] = field(default_factory=dict)  # data_ref -> valor (já deduplicado)
    rejeitadas: list[tuple[dict, str]] = field(default_factory=list)  # (registro bruto, motivo)
    duplicadas: int = 0
    total: int = 0

    @property
    def taxa_rejeicao(self) -> float:
        return len(self.rejeitadas) / self.total if self.total else 0.0


def _parse_data(valor) -> date:
    return datetime.strptime(str(valor).strip(), "%d/%m/%Y").date()


def _parse_valor(valor) -> Decimal:
    if valor is None or str(valor).strip() == "":
        raise InvalidOperation("valor vazio")
    d = Decimal(str(valor).strip().replace(",", "."))
    if not d.is_finite():
        raise InvalidOperation("valor não finito")
    return d


def transformar(serie: Serie, registros: list) -> ResultadoTransformacao:
    """Tipagem + validação de faixa + dedup por data (última ocorrência vence)."""
    res = ResultadoTransformacao(total=len(registros))
    for reg in registros:
        if not isinstance(reg, dict):
            res.rejeitadas.append(({"bruto": repr(reg)}, "registro não é objeto"))
            continue
        try:
            data_ref = _parse_data(reg.get("data"))
        except (TypeError, ValueError):
            res.rejeitadas.append((reg, f"data inválida: {reg.get('data')!r}"))
            continue
        try:
            valor = _parse_valor(reg.get("valor"))
        except (InvalidOperation, ValueError):
            res.rejeitadas.append((reg, f"valor inválido: {reg.get('valor')!r}"))
            continue
        if not (Decimal(str(serie.valor_min)) <= valor <= Decimal(str(serie.valor_max))):
            res.rejeitadas.append((reg, f"valor {valor} fora da faixa [{serie.valor_min}, {serie.valor_max}]"))
            continue
        if data_ref in res.validas:
            res.duplicadas += 1
        res.validas[data_ref] = valor
    return res


# --------------------------------------------------------------------------- carga
SQL_STAGE = """
CREATE TEMP TABLE IF NOT EXISTS _stage_observacao (
    codigo_serie INTEGER, data_ref DATE, valor NUMERIC(20, 8), chave TEXT
) ON COMMIT DROP
"""

# Merge com detecção de mudança: só toca a linha se o valor mudou (revisão do BCB).
# RETURNING (xmax = 0) distingue insert de update; linhas inalteradas não voltam.
SQL_MERGE = """
INSERT INTO silver.observacao AS o (codigo_serie, data_ref, valor, _bronze_chave, _run_id)
SELECT codigo_serie, data_ref, valor, chave, %s FROM _stage_observacao
ON CONFLICT (codigo_serie, data_ref) DO UPDATE SET
    valor_anterior = o.valor,
    valor          = EXCLUDED.valor,
    _bronze_chave  = EXCLUDED._bronze_chave,
    _run_id        = EXCLUDED._run_id,
    _atualizado_em = now()
WHERE o.valor IS DISTINCT FROM EXCLUDED.valor
RETURNING (xmax = 0) AS inserido
"""

SQL_REJEITADAS_LIMPA = "DELETE FROM silver.observacao_rejeitada WHERE _bronze_chave = %s"
SQL_REJEITADAS_INSERE = """
INSERT INTO silver.observacao_rejeitada (codigo_serie, registro, motivo, _bronze_chave, _run_id)
VALUES (%s, %s::jsonb, %s, %s, %s)
"""

SQL_CONTROLE = """
INSERT INTO silver.controle_bronze (chave, etag, codigo_serie, dt_ref, registros, validos, rejeitados, duplicados, _run_id)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (chave) DO UPDATE SET
    etag = EXCLUDED.etag, registros = EXCLUDED.registros, validos = EXCLUDED.validos,
    rejeitados = EXCLUDED.rejeitados, duplicados = EXCLUDED.duplicados,
    _run_id = EXCLUDED._run_id, processado_em = now()
"""


def carregar_serie(cur, codigo: int, lotes: list[tuple[dict, ResultadoTransformacao]], run_id: str) -> dict:
    """Aplica os lotes (objeto da Bronze + transformação) no cursor dado, numa transação do chamador.

    Os lotes chegam em ordem cronológica de extração. Eles são consolidados em memória (o objeto
    mais recente vence para cada data) e mesclados num único MERGE, que conta só a mudança
    líquida: reprocessar tudo não gera "atualizações" de ida e volta.
    """
    consolidado: dict[date, tuple[Decimal, str]] = {}
    for objeto, res in lotes:
        for data_ref, valor in res.validas.items():
            consolidado[data_ref] = (valor, objeto["chave"])

    inseridos = atualizados = 0
    cur.execute(SQL_STAGE)
    cur.execute("TRUNCATE _stage_observacao")
    if consolidado:
        cur.executemany(
            "INSERT INTO _stage_observacao VALUES (%s, %s, %s, %s)",
            [(codigo, d, v, chave) for d, (v, chave) in sorted(consolidado.items())],
        )
        cur.execute(SQL_MERGE, (run_id,))
        for (inserido,) in cur.fetchall():
            if inserido:
                inseridos += 1
            else:
                atualizados += 1

    for objeto, res in lotes:
        # Quarentena idempotente: substitui as rejeições do objeto em vez de acumular.
        cur.execute(SQL_REJEITADAS_LIMPA, (objeto["chave"],))
        if res.rejeitadas:
            cur.executemany(
                SQL_REJEITADAS_INSERE,
                [(codigo, json.dumps(r, ensure_ascii=False), m, objeto["chave"], run_id) for r, m in res.rejeitadas],
            )
        cur.execute(
            SQL_CONTROLE,
            (
                objeto["chave"], objeto["etag"], codigo, objeto["dt"], res.total, len(res.validas),
                len(res.rejeitadas), res.duplicadas, run_id,
            ),
        )
    return {"codigo": codigo, "objetos": len(lotes), "inseridos": inseridos, "atualizados": atualizados}
