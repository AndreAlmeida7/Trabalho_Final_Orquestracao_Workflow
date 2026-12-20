-- Camada Silver: dados limpos, tipados e deduplicados (1 linha por série por data).
CREATE SCHEMA IF NOT EXISTS silver;

-- Dimensão das séries (sincronizada a partir do catálogo em config.py).
CREATE TABLE IF NOT EXISTS silver.serie (
    codigo          INTEGER PRIMARY KEY,
    slug            TEXT        NOT NULL UNIQUE,
    nome            TEXT        NOT NULL,
    unidade         TEXT        NOT NULL,
    periodicidade   TEXT        NOT NULL CHECK (periodicidade IN ('diaria', 'mensal')),
    _atualizado_em  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Fato: observações. A PK garante idempotência; o merge só atualiza quando o valor muda.
CREATE TABLE IF NOT EXISTS silver.observacao (
    codigo_serie    INTEGER       NOT NULL REFERENCES silver.serie (codigo),
    data_ref        DATE          NOT NULL,
    valor           NUMERIC(20, 8) NOT NULL,
    valor_anterior  NUMERIC(20, 8),                       -- valor antes da última revisão do BCB
    _bronze_chave   TEXT          NOT NULL,               -- linhagem: objeto da Bronze de origem
    _run_id         TEXT          NOT NULL,
    _inserido_em    TIMESTAMPTZ   NOT NULL DEFAULT now(),
    _atualizado_em  TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (codigo_serie, data_ref)
);

-- Quarentena: registros que não passaram na tipagem/validação, com o motivo.
CREATE TABLE IF NOT EXISTS silver.observacao_rejeitada (
    id              BIGSERIAL PRIMARY KEY,
    codigo_serie    INTEGER     NOT NULL,
    registro        JSONB       NOT NULL,
    motivo          TEXT        NOT NULL,
    _bronze_chave   TEXT        NOT NULL,
    _run_id         TEXT        NOT NULL,
    _rejeitado_em   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_rejeitada_chave ON silver.observacao_rejeitada (_bronze_chave);

-- Controle de consumo da Bronze (CDC por objeto): chave + ETag já processados.
-- Objeto novo ou com ETag diferente (run reexecutada) = pendente.
CREATE TABLE IF NOT EXISTS silver.controle_bronze (
    chave           TEXT PRIMARY KEY,
    etag            TEXT        NOT NULL,
    codigo_serie    INTEGER     NOT NULL,
    dt_ref          DATE        NOT NULL,
    registros       INTEGER     NOT NULL,
    validos         INTEGER     NOT NULL,
    rejeitados      INTEGER     NOT NULL,
    duplicados      INTEGER     NOT NULL,
    _run_id         TEXT        NOT NULL,
    processado_em   TIMESTAMPTZ NOT NULL DEFAULT now()
);
