"""Assets que ligam as camadas (data-aware scheduling do Airflow 3).

Bronze publica ``BRONZE_SGS`` → dispara a DAG Silver.
Silver publica ``SILVER_OBSERVACOES`` só quando algo mudou → dispara a DAG Gold.
Gold publica ``GOLD_INDICADORES`` para consumidores externos (e para a linhagem na UI).
"""

from airflow.sdk import Asset

from medalhao.config import BRONZE_BUCKET, BRONZE_PREFIXO

BRONZE_SGS = Asset(name="bronze_sgs", uri=f"s3://{BRONZE_BUCKET}/{BRONZE_PREFIXO}")
SILVER_OBSERVACOES = Asset(name="silver_observacoes", uri="postgres://dw:5432/medalhao/silver/observacao")
GOLD_INDICADORES = Asset(name="gold_indicadores", uri="postgres://dw:5432/medalhao/gold/indicadores_mensais")
