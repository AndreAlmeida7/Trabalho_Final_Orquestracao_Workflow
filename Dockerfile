# Imagem do Airflow do projeto: oficial + dependências fixadas pelo arquivo de constraints da versão.
# Preferido a _PIP_ADDITIONAL_REQUIREMENTS, que reinstala pacotes a cada subida do container.
ARG AIRFLOW_VERSION=3.4.1
FROM apache/airflow:${AIRFLOW_VERSION}

ARG AIRFLOW_VERSION
COPY requirements.txt requirements-dev.txt /tmp/

RUN PYV="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')" \
 && pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      -r /tmp/requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYV}.txt" \
 && pip install --no-cache-dir -r /tmp/requirements-dev.txt
