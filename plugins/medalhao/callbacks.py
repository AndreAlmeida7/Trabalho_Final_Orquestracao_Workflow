"""Callbacks de ciclo de vida, alertas e Deadline Alert.

Alerta: se ``ALERTA_WEBHOOK_URL`` estiver definido (Slack/Teams/Discord/Google Chat aceitam
``{"text": ...}``), o alerta é enviado por POST; senão é SIMULADO como log estruturado, igual
ao trabalho da ShopBrasil. A assinatura não muda entre os dois modos.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os

import requests

log = logging.getLogger("medalhao.alertas")


def enviar_alerta(titulo: str, payload: dict) -> None:
    url = os.getenv("ALERTA_WEBHOOK_URL", "").strip()
    texto = f"[medalhao] {titulo}\n```{json.dumps(payload, default=str, ensure_ascii=False, indent=2)}```"
    if not url:
        log.error("[ALERTA SIMULADO] %s | %s", titulo, json.dumps(payload, default=str, ensure_ascii=False))
        return
    try:
        requests.post(url, json={"text": texto}, timeout=10).raise_for_status()
        log.warning("Alerta enviado ao webhook: %s", titulo)
    except requests.RequestException as erro:
        # Alerta nunca derruba a task: registra e segue.
        log.error("Falha ao enviar alerta (%s). Conteúdo: %s", erro, texto)


def _resumo_ti(context) -> dict:
    ti = context.get("ti") or context.get("task_instance")
    return {
        "dag_id": getattr(ti, "dag_id", None),
        "task_id": getattr(ti, "task_id", None),
        "map_index": getattr(ti, "map_index", None),
        "run_id": context.get("run_id"),
        "tentativa": getattr(ti, "try_number", None),
        "max_tentativas": (getattr(ti, "max_tries", 0) or 0) + 1,
        "log_url": getattr(ti, "log_url", None),
    }


# --------------------------------------------------------------------------- task
def ao_sucesso(context) -> None:
    info = _resumo_ti(context)
    log.info("Task %s[%s] concluída na tentativa %s.", info["task_id"], info["map_index"], info["tentativa"])


def ao_retentar(context) -> None:
    info = _resumo_ti(context)
    log.warning(
        "Task %s[%s] falhou na tentativa %s/%s e vai retentar com backoff. Erro: %r",
        info["task_id"], info["map_index"], info["tentativa"], info["max_tentativas"], context.get("exception"),
    )


def ao_falhar(context) -> None:
    info = _resumo_ti(context)
    info["erro"] = repr(context.get("exception"))
    enviar_alerta(f"Falha definitiva em {info['dag_id']}.{info['task_id']}", info)


# --------------------------------------------------------------------------- dag
def dag_sucesso(context) -> None:
    dag_run = context.get("dag_run")
    log.info("DAG run %s concluída com sucesso.", getattr(dag_run, "run_id", None))


def dag_falhou(context) -> None:
    dag_run = context.get("dag_run")
    enviar_alerta(
        f"DAG run falhou: {getattr(dag_run, 'dag_id', None)}",
        {"run_id": getattr(dag_run, "run_id", None), "motivo": context.get("reason")},
    )


# --------------------------------------------------------------------------- deadline (triggerer)
async def prazo_estourado(context: dict, **kwargs) -> None:
    """Executado pelo triggerer quando a run passa do prazo (substitui o SLA do Airflow 2)."""
    dag_run = context.get("dag_run") or {}

    def _campo(nome):  # o triggerer pode entregar o dag_run como objeto ou como dict serializado
        return dag_run.get(nome) if isinstance(dag_run, dict) else getattr(dag_run, nome, None)

    payload = {
        "dag_id": _campo("dag_id") or kwargs.get("dag_id"),
        "run_id": _campo("run_id"),
        "prazo_min": kwargs.get("prazo_min"),
    }
    await asyncio.to_thread(enviar_alerta, f"Prazo estourado em {payload['dag_id']}", payload)
