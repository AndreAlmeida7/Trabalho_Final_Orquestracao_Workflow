"""Lista os objetos da Bronze e quantas versões cada um tem (prova de idempotência + auditoria).

Uso: docker compose exec airflow-scheduler python /opt/airflow/scripts/versoes_bronze.py
"""

from collections import Counter

from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from medalhao.config import BRONZE_BUCKET, S3_CONN_ID

cliente = S3Hook(aws_conn_id=S3_CONN_ID).get_conn()
versoes: Counter = Counter()
for pagina in cliente.get_paginator("list_object_versions").paginate(Bucket=BRONZE_BUCKET):
    for v in pagina.get("Versions", []):
        versoes[v["Key"]] += 1

print(f"{'objeto':<70} versões")
for chave, qtd in sorted(versoes.items()):
    print(f"{chave:<70} {qtd}")
print(f"\n{len(versoes)} objetos vigentes, {sum(versoes.values())} versões no total")
