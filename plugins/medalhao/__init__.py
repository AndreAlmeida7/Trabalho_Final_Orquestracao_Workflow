"""Pacote de apoio do pipeline Medalhão (SGS/BCB → Bronze MinIO → Silver/Gold Postgres).

Fica em ``plugins/`` porque no Airflow 3 essa é a pasta que entra no ``sys.path`` de todos os
componentes (dag-processor, scheduler/LocalExecutor e triggerer). O triggerer precisa importar
``medalhao.callbacks`` para executar o callback assíncrono do Deadline Alert.
"""
