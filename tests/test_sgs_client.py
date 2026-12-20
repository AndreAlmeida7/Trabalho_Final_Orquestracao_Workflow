from datetime import date

import pytest
import requests
import responses

from medalhao.sgs_client import (
    JANELA_MAXIMA_DIAS,
    SGSIndisponivel,
    SGSRequisicaoInvalida,
    buscar_serie,
    janelas,
)

BASE = "https://api.bcb.gov.br/dados/serie"
URL_432 = f"{BASE}/bcdata.sgs.432/dados"


def test_janelas_respeitam_limite_e_sao_contiguas():
    blocos = list(janelas(date(2010, 1, 1), date(2026, 12, 18)))
    assert blocos[0][0] == date(2010, 1, 1)
    assert blocos[-1][1] == date(2026, 12, 18)
    for (ini, fim), (prox_ini, _) in zip(blocos, blocos[1:]):
        assert (fim - ini).days + 1 <= JANELA_MAXIMA_DIAS
        assert (prox_ini - fim).days == 1  # sem buraco nem sobreposição


def test_janela_invertida_falha():
    with pytest.raises(ValueError):
        list(janelas(date(2026, 2, 1), date(2026, 1, 1)))


@responses.activate
def test_busca_formata_datas_e_concatena_blocos():
    responses.add(responses.GET, URL_432, json=[{"data": "01/01/2016", "valor": "14.25"}])
    responses.add(responses.GET, URL_432, json=[{"data": "02/01/2021", "valor": "2.00"}])
    responses.add(responses.GET, URL_432, json=[{"data": "18/12/2026", "valor": "15.00"}])

    dados = buscar_serie(BASE, 432, date(2016, 1, 1), date(2026, 12, 18))

    assert [d["valor"] for d in dados] == ["14.25", "2.00", "15.00"]
    primeira = responses.calls[0].request
    assert "dataInicial=01%2F01%2F2016" in primeira.url
    assert "formato=json" in primeira.url


@responses.activate
def test_404_significa_periodo_sem_dados():
    responses.add(responses.GET, URL_432, status=404)
    assert buscar_serie(BASE, 432, date(2026, 12, 1), date(2026, 12, 18)) == []


@responses.activate
@pytest.mark.parametrize("status", [500, 503])
def test_5xx_e_transitorio(status):
    responses.add(responses.GET, URL_432, status=status)
    with pytest.raises(SGSIndisponivel):
        buscar_serie(BASE, 432, date(2026, 12, 1), date(2026, 12, 18))


@responses.activate
def test_400_e_definitivo():
    responses.add(responses.GET, URL_432, status=400, body="parametro invalido")
    with pytest.raises(SGSRequisicaoInvalida):
        buscar_serie(BASE, 432, date(2026, 12, 1), date(2026, 12, 18))


@responses.activate
def test_html_de_gateway_e_transitorio():
    responses.add(responses.GET, URL_432, body="<html>gateway</html>", status=200)
    with pytest.raises(SGSIndisponivel):
        buscar_serie(BASE, 432, date(2026, 12, 1), date(2026, 12, 18))


@responses.activate
def test_payload_fora_do_contrato_e_definitivo():
    responses.add(responses.GET, URL_432, json={"erro": "Value(s) not found"})
    with pytest.raises(SGSRequisicaoInvalida):
        buscar_serie(BASE, 432, date(2026, 12, 1), date(2026, 12, 18))


@responses.activate
def test_falha_de_rede_e_transitoria():
    responses.add(responses.GET, URL_432, body=requests.ConnectionError("sem rota"))
    with pytest.raises(SGSIndisponivel):
        buscar_serie(BASE, 432, date(2026, 12, 1), date(2026, 12, 18))
