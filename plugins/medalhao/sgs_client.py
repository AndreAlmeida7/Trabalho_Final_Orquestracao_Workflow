"""Cliente da API SGS do Banco Central (BCData/SGS).

Endpoint: ``{base}/bcdata.sgs.{codigo}/dados?formato=json&dataInicial=dd/MM/aaaa&dataFinal=dd/MM/aaaa``

Pontos do contrato que moldam o cliente:
- desde 26/03/2025 a consulta exige filtro de datas e a janela não pode passar de 10 anos →
  janelas longas são quebradas em blocos (``JANELA_MAXIMA_DIAS``);
- a resposta é uma lista ``[{"data": "dd/MM/aaaa", "valor": "1.23"}, ...]``.

Os erros são classificados para a política de retry da task:
- ``SGSIndisponivel``: transitório (timeout, conexão, 429, 5xx, corpo não-JSON de gateway) → retry com backoff;
- ``SGSRequisicaoInvalida``: definitivo (4xx, payload fora do contrato) → falha sem retry.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from datetime import date, timedelta

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

log = logging.getLogger(__name__)

TIMEOUT = (5, 60)  # (connect, read) em segundos
JANELA_MAXIMA_DIAS = 5 * 365  # bem abaixo do limite de 10 anos da API


class SGSErro(Exception):
    """Erro base do cliente SGS."""


class SGSIndisponivel(SGSErro):
    """Falha transitória: vale retentar."""


class SGSRequisicaoInvalida(SGSErro):
    """Falha definitiva: retentar não resolve."""


def janelas(inicio: date, fim: date, max_dias: int = JANELA_MAXIMA_DIAS) -> Iterator[tuple[date, date]]:
    """Quebra [inicio, fim] em blocos contíguos de no máximo ``max_dias`` dias (inclusivo)."""
    if inicio > fim:
        raise ValueError(f"inicio ({inicio}) maior que fim ({fim})")
    atual = inicio
    while atual <= fim:
        bloco_fim = min(atual + timedelta(days=max_dias - 1), fim)
        yield atual, bloco_fim
        atual = bloco_fim + timedelta(days=1)


def _sessao() -> requests.Session:
    # Retry curto de transporte para soluços de rede. A resiliência "de verdade" (minutos de espera,
    # visível na UI) fica com o retry da task no Airflow.
    retry = Retry(
        total=2,
        backoff_factor=1,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    s = requests.Session()
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.mount("http://", HTTPAdapter(max_retries=retry))
    s.headers.update({"Accept": "application/json", "User-Agent": "medalhao-airflow/1.0"})
    return s


def _fmt(d: date) -> str:
    return d.strftime("%d/%m/%Y")


def _buscar_bloco(sessao: requests.Session, base_url: str, codigo: int, inicio: date, fim: date) -> list[dict]:
    url = f"{base_url.rstrip('/')}/bcdata.sgs.{codigo}/dados"
    params = {"formato": "json", "dataInicial": _fmt(inicio), "dataFinal": _fmt(fim)}
    try:
        resp = sessao.get(url, params=params, timeout=TIMEOUT)
    except requests.RequestException as erro:
        raise SGSIndisponivel(f"série {codigo}: falha de rede ({type(erro).__name__}: {erro})") from erro

    if resp.status_code == 404:
        # O SGS responde 404 quando não há valores no período (ex.: IPCA no meio do mês).
        log.warning("série %s: sem valores entre %s e %s (HTTP 404)", codigo, inicio, fim)
        return []
    if resp.status_code == 429 or resp.status_code >= 500:
        raise SGSIndisponivel(f"série {codigo}: HTTP {resp.status_code}")
    if resp.status_code >= 400:
        raise SGSRequisicaoInvalida(f"série {codigo}: HTTP {resp.status_code} - {resp.text[:200]}")

    try:
        dados = resp.json()
    except ValueError as erro:
        # Página HTML de gateway/WAF no lugar do JSON: costuma ser intermitente.
        raise SGSIndisponivel(f"série {codigo}: resposta não é JSON ({resp.text[:120]!r})") from erro

    if isinstance(dados, dict) and ("erro" in dados or "error" in dados):
        raise SGSRequisicaoInvalida(f"série {codigo}: API retornou erro {dados}")
    if not isinstance(dados, list):
        raise SGSRequisicaoInvalida(f"série {codigo}: esperado lista, veio {type(dados).__name__}")
    return dados


def buscar_serie(base_url: str, codigo: int, inicio: date, fim: date) -> list[dict]:
    """Busca a série no período, bloco a bloco. Devolve os registros brutos, sem transformação."""
    registros: list[dict] = []
    with _sessao() as sessao:
        for bloco_inicio, bloco_fim in janelas(inicio, fim):
            bloco = _buscar_bloco(sessao, base_url, codigo, bloco_inicio, bloco_fim)
            log.info("série %s: %d registros entre %s e %s", codigo, len(bloco), bloco_inicio, bloco_fim)
            registros.extend(bloco)
    return registros
