"""Política de retry por tipo de erro (``retry_policy``, Airflow 3).

O ``retries`` + backoff exponencial da task continua valendo; a política só decide, olhando a
exceção real, se a falha merece retry. Mesmo raciocínio do trabalho da ShopBrasil
("falha de API ≠ falha de schema"), agora declarativo em vez de espalhado em ``try/except``.
"""

from datetime import timedelta

from airflow.sdk import ExceptionRetryPolicy, RetryAction, RetryRule

from medalhao.sgs_client import SGSIndisponivel, SGSRequisicaoInvalida

POLITICA_API_SGS = ExceptionRetryPolicy(
    rules=[
        RetryRule(
            exception=SGSRequisicaoInvalida,
            action=RetryAction.FAIL,
            reason="Requisição/contrato inválido na API SGS: retentar não resolve",
        ),
        RetryRule(
            exception=SGSIndisponivel,
            action=RetryAction.RETRY,
            reason="API SGS instável: retry com backoff exponencial",
        ),
        RetryRule(
            exception="botocore.exceptions.EndpointConnectionError",
            action=RetryAction.RETRY,
            retry_delay=timedelta(seconds=20),
            reason="MinIO fora do ar: retry",
        ),
    ],
    default=RetryAction.DEFAULT,
)
