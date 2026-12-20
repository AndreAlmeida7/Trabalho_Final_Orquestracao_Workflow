-- Camada Gold: métricas prontas para consumo analítico.
CREATE SCHEMA IF NOT EXISTS gold;

-- Indicadores macro por mês (taxas em pontos percentuais).
CREATE TABLE IF NOT EXISTS gold.indicadores_mensais (
    mes                  DATE PRIMARY KEY,           -- primeiro dia do mês
    mes_completo         BOOLEAN       NOT NULL,     -- falso para o mês corrente (parcial)
    selic_meta_fim_mes   NUMERIC(8, 4),              -- meta Selic vigente no último dia com dado
    selic_acumulada_mes  NUMERIC(12, 6),
    cdi_acumulado_mes    NUMERIC(12, 6),
    dias_uteis           INTEGER       NOT NULL,     -- dias com CDI no mês
    ipca_mes             NUMERIC(8, 4),
    ipca_12m             NUMERIC(12, 6),             -- nulo até haver 12 meses de IPCA
    cdi_12m              NUMERIC(12, 6),
    juro_real_12m        NUMERIC(12, 6),             -- (1 + CDI 12m) / (1 + IPCA 12m) - 1
    dolar_medio          NUMERIC(12, 6),
    dolar_fim_mes        NUMERIC(12, 6),
    dolar_var_mes_pct    NUMERIC(12, 6),
    _run_id              TEXT          NOT NULL,
    _atualizado_em       TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- Dólar diário com indicadores técnicos.
CREATE TABLE IF NOT EXISTS gold.dolar_diario (
    data_ref                    DATE PRIMARY KEY,
    cotacao                     NUMERIC(12, 6) NOT NULL,
    variacao_dia_pct            NUMERIC(12, 6),
    mm_21                       NUMERIC(12, 6),   -- média móvel de 21 pregões (~1 mês)
    mm_63                       NUMERIC(12, 6),   -- média móvel de 63 pregões (~1 trimestre)
    volatilidade_21d_anual_pct  NUMERIC(12, 6),   -- desvio dos log-retornos de 21 pregões x raiz(252)
    _run_id                     TEXT          NOT NULL,
    _atualizado_em              TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- Painel com a foto mais recente (usado na demo e por quem só quer "o número de hoje").
CREATE OR REPLACE VIEW gold.vw_painel_atual AS
WITH ultimo_mes AS (
    SELECT * FROM gold.indicadores_mensais ORDER BY mes DESC LIMIT 1
), ultimo_fechado AS (
    SELECT * FROM gold.indicadores_mensais WHERE ipca_12m IS NOT NULL ORDER BY mes DESC LIMIT 1
), ultimo_dolar AS (
    SELECT * FROM gold.dolar_diario ORDER BY data_ref DESC LIMIT 1
)
SELECT um.selic_meta_fim_mes          AS selic_meta_atual,
       uf.mes                         AS mes_ref_12m,
       uf.ipca_12m,
       uf.cdi_12m,
       uf.juro_real_12m,
       ud.data_ref                    AS data_dolar,
       ud.cotacao                     AS dolar,
       ud.mm_21                       AS dolar_mm_21,
       ud.volatilidade_21d_anual_pct  AS dolar_vol_21d_anual_pct
FROM ultimo_mes um
CROSS JOIN ultimo_fechado uf
CROSS JOIN ultimo_dolar ud;
