from datetime import date
from decimal import Decimal

from medalhao.config import SERIES_POR_CODIGO
from medalhao.silver import transformar

DOLAR = SERIES_POR_CODIGO[1]


def test_tipagem_data_e_valor():
    res = transformar(DOLAR, [{"data": "18/12/2026", "valor": "5.4321"}])
    assert res.validas == {date(2026, 12, 18): Decimal("5.4321")}
    assert res.rejeitadas == []


def test_aceita_virgula_decimal():
    res = transformar(DOLAR, [{"data": "18/12/2026", "valor": "5,43"}])
    assert res.validas[date(2026, 12, 18)] == Decimal("5.43")


def test_dedup_ultima_ocorrencia_vence():
    res = transformar(
        DOLAR,
        [{"data": "18/12/2026", "valor": "5.40"}, {"data": "18/12/2026", "valor": "5.50"}],
    )
    assert res.duplicadas == 1
    assert res.validas[date(2026, 12, 18)] == Decimal("5.50")


def test_rejeita_com_motivo():
    res = transformar(
        DOLAR,
        [
            {"data": "31/02/2026", "valor": "5.0"},  # data impossível
            {"data": "18/12/2026", "valor": ""},  # valor vazio
            {"data": "17/12/2026", "valor": "abc"},  # valor não numérico
            {"data": "16/12/2026", "valor": "500"},  # fora da faixa do dólar
            "lixo",  # nem é objeto
            {"data": "15/12/2026", "valor": "5.1"},  # válido
        ],
    )
    assert len(res.validas) == 1
    motivos = [m for _, m in res.rejeitadas]
    assert len(motivos) == 5
    assert any("data inválida" in m for m in motivos)
    assert any("fora da faixa" in m for m in motivos)
    assert res.taxa_rejeicao == 5 / 6


def test_lista_vazia_nao_quebra():
    res = transformar(DOLAR, [])
    assert res.total == 0 and res.taxa_rejeicao == 0.0
