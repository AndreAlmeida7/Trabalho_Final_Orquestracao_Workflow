from datetime import date

import pytest

from medalhao import bronze
from medalhao.config import SERIES_POR_CODIGO

CDI = SERIES_POR_CODIGO[12]
IPCA = SERIES_POR_CODIGO[433]
REF = date(2026, 12, 18)


def test_chave_e_parse_sao_inversos():
    chave = bronze.chave_objeto(12, REF, date(2026, 12, 3), REF)
    assert chave == "sgs/serie=12/dt=2026-12-18/2026-12-03_2026-12-18.json"
    assert bronze.parse_chave(chave) == {
        "codigo": 12, "dt": REF, "inicio": date(2026, 12, 3), "fim": REF,
    }


def test_parse_ignora_arquivo_fora_do_layout():
    assert bronze.parse_chave("sgs/serie=12/README.txt") is None


def test_primeira_coleta_e_historica():
    inicio, fim, modo = bronze.planejar_janela(CDI, REF, marca_dagua=None)
    assert (inicio, fim, modo) == (CDI.inicio_historico, REF, "historica")


def test_incremental_parte_da_marca_dagua_menos_lookback():
    inicio, fim, modo = bronze.planejar_janela(CDI, REF, marca_dagua=date(2026, 12, 17))
    assert modo == "incremental"
    assert fim == REF
    assert (date(2026, 12, 17) - inicio).days == CDI.janela_incremental_dias


def test_incremental_cobre_buraco_quando_pipeline_ficou_parado():
    # Última extração foi há 2 meses: a janela começa antes disso, não em REF - lookback.
    inicio, _, _ = bronze.planejar_janela(CDI, REF, marca_dagua=date(2026, 10, 1))
    assert inicio < date(2026, 10, 1)


def test_ipca_tem_lookback_maior_para_pegar_publicacao_do_mes_anterior():
    inicio, _, _ = bronze.planejar_janela(IPCA, REF, marca_dagua=date(2026, 12, 17))
    assert inicio <= date(2026, 11, 1)  # IPCA de novembro (datado 01/11) entra na janela


def test_janela_manual_tem_prioridade():
    inicio, fim, modo = bronze.planejar_janela(
        CDI, REF, marca_dagua=date(2026, 12, 17), data_inicio=date(2024, 1, 1), data_fim=date(2024, 12, 31)
    )
    assert (inicio, fim, modo) == (date(2024, 1, 1), date(2024, 12, 31), "manual")


def test_janela_manual_invertida_falha():
    with pytest.raises(ValueError):
        bronze.planejar_janela(CDI, REF, None, data_inicio=date(2026, 12, 31), data_fim=date(2026, 1, 1))


def test_planejamento_e_deterministico_para_a_mesma_run():
    # Idempotência: a mesma run (mesma ref e mesma marca d'água) gera a mesma janela e a mesma chave.
    a = bronze.planejar_janela(CDI, REF, date(2026, 12, 17))
    b = bronze.planejar_janela(CDI, REF, date(2026, 12, 17))
    assert a == b
    assert bronze.chave_objeto(12, REF, a[0], a[1]) == bronze.chave_objeto(12, REF, b[0], b[1])


def test_envelope_guarda_metadados_e_hash_estavel():
    regs = [{"data": "18/12/2026", "valor": "0.05"}]
    e1 = bronze.montar_envelope(CDI, REF, REF, "incremental", regs, "run_1", "http://x")
    e2 = bronze.montar_envelope(CDI, REF, REF, "incremental", list(regs), "run_2", "http://x")
    assert e1["qtd_registros"] == 1
    assert e1["serie"]["codigo"] == 12
    assert e1["sha256_registros"] == e2["sha256_registros"]  # mesmo dado, mesmo hash
