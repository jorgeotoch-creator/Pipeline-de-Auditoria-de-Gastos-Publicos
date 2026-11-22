import json

import pytest
import requests

from bronze import extract
from bronze.extract import ExtractionError, extract_pages, fetch_page


class FakeResponse:
    def __init__(self, status=200, data=None, headers=None):
        self.status_code = status
        self._data = data if data is not None else []
        self.headers = headers or {}

    def json(self):
        return self._data

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")


class FakeSession:
    """Devolve as respostas em sequência; Exception na lista = levanta."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = 0

    def get(self, url, params=None, timeout=None):
        self.calls += 1
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_retry_recupera_apos_502_e_timeout():
    sess = FakeSession([FakeResponse(502), requests.Timeout("lento"), FakeResponse(200, [{"id": 1}])])
    sleeps = []
    out = fetch_page(sess, "http://x", {}, sleep=sleeps.append)
    assert out == [{"id": 1}]
    assert sess.calls == 3
    assert len(sleeps) == 2


def test_backoff_cresce_exponencialmente():
    # limites do jitter: [delay/2, delay] com delay = base * 2^tentativa
    for attempt in range(4):
        d = extract.backoff_delay(attempt, base=2.0, cap=60.0)
        assert 2.0 * 2**attempt / 2 <= d <= 2.0 * 2**attempt


def test_desiste_apos_max_retries():
    sess = FakeSession([FakeResponse(504)] * 3)
    with pytest.raises(ExtractionError):
        fetch_page(sess, "http://x", {}, max_retries=2, sleep=lambda s: None)
    assert sess.calls == 3


def test_401_nao_e_repetido():
    sess = FakeSession([FakeResponse(401)])
    with pytest.raises(requests.HTTPError):
        fetch_page(sess, "http://x", {}, sleep=lambda s: None)
    assert sess.calls == 1


def test_paginacao_salva_json_e_retoma(tmp_path):
    pages = [FakeResponse(200, [{"a": 1}, {"a": 2}]), FakeResponse(200, [{"a": 3}]), FakeResponse(200, [])]
    sess = FakeSession(pages)
    out = tmp_path / "bronze"
    result = extract_pages("/despesas", {}, out, session=sess, request_interval=0, sleep=lambda s: None)
    assert result["pages"] == 2 and result["records"] == 3
    assert json.loads((out / "page_0001.json").read_text()) == [{"a": 1}, {"a": 2}]

    # segunda execução: páginas 1 e 2 já existem, só consulta a página 3 (vazia)
    sess2 = FakeSession([FakeResponse(200, [])])
    result2 = extract_pages("/despesas", {}, out, session=sess2, request_interval=0, sleep=lambda s: None)
    assert sess2.calls == 1 and result2["records"] == 3


def test_falha_simulada_esgota_tentativas_sem_chamar_a_api():
    sess = FakeSession([FakeResponse(200, [{"id": 1}])] * 5)
    with pytest.raises(ExtractionError):
        fetch_page(sess, "http://x", {}, max_retries=2, failure_rate=1.0, sleep=lambda s: None)
    assert sess.calls == 0  # todas as tentativas morreram antes de chegar na API
