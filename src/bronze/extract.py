"""Camada Bronze: extração paginada da API do Portal da Transparência.

- Retry com Exponential Backoff (+ jitter) para timeouts e erros 429/5xx (RNF01)
- Paginação até a API devolver lista vazia (RF01)
- Grava o JSON bruto, sem alterar nada, de forma atômica e retomável
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import random
import re
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

log = logging.getLogger("bronze.extract")

BASE_URL = os.getenv("PORTAL_BASE_URL", "https://api.portaldatransparencia.gov.br/api-de-dados")
RETRY_STATUS = {429, 500, 502, 503, 504}
RETRY_EXCEPTIONS = (
    requests.ConnectionError,
    requests.Timeout,
    requests.exceptions.ChunkedEncodingError,
)


class ExtractionError(Exception):
    """Esgotou as tentativas de retry."""


class _RetryableStatus(Exception):
    def __init__(self, status: int, retry_after: str | None = None):
        super().__init__(f"HTTP {status}")
        self.retry_after = retry_after


def backoff_delay(attempt: int, base: float, cap: float) -> float:
    """Backoff exponencial com jitter: ~base * 2^attempt, limitado a `cap`."""
    delay = min(cap, base * (2 ** attempt))
    return delay / 2 + random.uniform(0, delay / 2)


def fetch_page(
    session: requests.Session,
    url: str,
    params: dict,
    *,
    max_retries: int = 5,
    base_delay: float = 2.0,
    max_delay: float = 60.0,
    timeout: float = 30.0,
    failure_rate: float = 0.0,
    sleep=time.sleep,
):
    """Busca uma página, repetindo em caso de falha transitória."""
    for attempt in range(max_retries + 1):
        try:
            if failure_rate and random.random() < failure_rate:
                raise random.choice([
                    requests.ConnectionError("falha simulada: conexão derrubada"),
                    requests.Timeout("falha simulada: timeout"),
                    _RetryableStatus(502),
                    _RetryableStatus(504),
                ])
            resp = session.get(url, params=params, timeout=timeout)
            if resp.status_code in RETRY_STATUS:
                raise _RetryableStatus(resp.status_code, resp.headers.get("Retry-After"))
            if resp.status_code >= 400:  # 400/401/403/404 NÃO são repetidos
                log.error("API respondeu %s: %s", resp.status_code, str(getattr(resp, "text", ""))[:500])
            resp.raise_for_status()
            return resp.json()
        except (*RETRY_EXCEPTIONS, _RetryableStatus) as exc:
            if attempt == max_retries:
                raise ExtractionError(
                    f"Falhou após {max_retries + 1} tentativas: {url} {params}"
                ) from exc
            delay = backoff_delay(attempt, base_delay, max_delay)
            retry_after = getattr(exc, "retry_after", None)
            if retry_after and retry_after.isdigit():
                delay = max(delay, float(retry_after))
            log.warning(
                "Tentativa %d/%d falhou (%s). Nova tentativa em %.1fs",
                attempt + 1, max_retries + 1, exc, delay,
            )
            sleep(delay)


def _write_json_atomic(path: Path, payload) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)  # nunca deixa arquivo pela metade


def extract_pages(
    endpoint: str,
    params: dict,
    out_dir: Path,
    *,
    session: requests.Session | None = None,
    max_pages: int | None = None,
    request_interval: float = 0.2,
    overwrite: bool = False,
    **fetch_kwargs,
) -> dict:
    """Pagina o endpoint e salva cada página em out_dir/page_NNNN.json."""
    out_dir.mkdir(parents=True, exist_ok=True)
    session = session or build_session()
    url = f"{BASE_URL.rstrip('/')}/{endpoint.lstrip('/')}"

    page, pages_saved, records = 1, 0, 0
    while max_pages is None or page <= max_pages:
        target = out_dir / f"page_{page:04d}.json"
        if target.exists() and not overwrite:
            log.info("Página %d já existe, pulando (retomada)", page)
            records += len(json.loads(target.read_text(encoding="utf-8")))
            pages_saved += 1
            page += 1
            continue

        data = fetch_page(session, url, {**params, "pagina": page}, **fetch_kwargs)
        if not data:  # lista vazia = acabou
            break
        _write_json_atomic(target, data)
        pages_saved += 1
        records += len(data)
        log.info("Página %d salva (%d registros)", page, len(data))
        page += 1
        time.sleep(request_interval)  # respeita o limite de requisições da API

    manifest = {
        "endpoint": endpoint,
        "params": params,
        "pages": pages_saved,
        "records": records,
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    _write_json_atomic(out_dir / "_manifest.json", manifest)
    return manifest


def build_session() -> requests.Session:
    session = requests.Session()
    key = os.getenv("PORTAL_API_KEY")
    if not key:
        raise RuntimeError("Defina PORTAL_API_KEY no .env")
    session.headers.update({"chave-api-dados": key, "Accept": "application/json"})
    return session


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


def main() -> None:
    parser = argparse.ArgumentParser(description="Extração Bronze - Portal da Transparência")
    parser.add_argument("--endpoint", required=True, help="ex.: /despesas/documentos")
    parser.add_argument("--param", action="append", default=[], metavar="CHAVE=VALOR",
                        help="parâmetro da API (repita para vários)")
    parser.add_argument("--partition", default=datetime.now(timezone.utc).strftime("%Y-%m-%d"))
    parser.add_argument("--max-pages", type=int)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    params = dict(p.split("=", 1) for p in args.param)
    out_dir = Path(os.getenv("BRONZE_DIR", "data/bronze")) / _slug(args.endpoint) / args.partition
    result = extract_pages(
        args.endpoint, params, out_dir, max_pages=args.max_pages,
        failure_rate=float(os.getenv("SIMULATE_FAILURE_RATE", "0")),
    )
    log.info("Concluído: %s", result)


if __name__ == "__main__":
    main()
