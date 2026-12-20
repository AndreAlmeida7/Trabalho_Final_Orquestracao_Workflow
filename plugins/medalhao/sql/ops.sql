-- Schema operacional: auditoria das execuções por camada (observabilidade fora da UI do Airflow).
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.auditoria_execucao (
    camada         TEXT        NOT NULL,           -- bronze | silver | gold
    dag_id         TEXT        NOT NULL,
    run_id         TEXT        NOT NULL,
    resumo         JSONB       NOT NULL,
    execucoes      INTEGER     NOT NULL DEFAULT 1, -- quantas vezes a mesma run foi (re)executada
    registrado_em  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (camada, run_id)
);
