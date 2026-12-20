"""Cria o bucket da Bronze no MinIO com versionamento ligado (idempotente).

Roda no airflow-init. A imagem da MinIO usada é distroless (sem shell nem mc), então a
preparação é feita daqui, com boto3, esperando o MinIO ficar pronto.
"""

import os
import sys
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError

ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
BUCKET = os.getenv("BRONZE_BUCKET", "medalhao-bronze")

s3 = boto3.client(
    "s3",
    endpoint_url=ENDPOINT,
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
    region_name="us-east-1",
    config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 1}),
)

for tentativa in range(1, 31):
    try:
        s3.list_buckets()
        break
    except (EndpointConnectionError, ClientError) as erro:
        print(f"MinIO ainda não respondeu ({tentativa}/30): {erro}")
        time.sleep(2)
else:
    sys.exit("MinIO não ficou pronto a tempo")

existentes = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
if BUCKET not in existentes:
    s3.create_bucket(Bucket=BUCKET)
    print(f"Bucket {BUCKET} criado")
# Versionamento: reexecutar uma run sobrescreve o objeto, mas a versão anterior fica auditável.
s3.put_bucket_versioning(Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"})
print(f"Bucket {BUCKET} pronto com versionamento ligado")
