"""Camada Gold (RF04): cria o Star Schema e faz a carga incremental (UPSERT) a partir da Silver."""
import logging
from pathlib import Path

from common.db import get_engine

log = logging.getLogger("gold.load")
SQL_DIR = Path(__file__).parent


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    engine = get_engine()
    with engine.begin() as conn:  # tudo ou nada
        conn.exec_driver_sql((SQL_DIR / "ddl.sql").read_text(encoding="utf-8"))
        conn.exec_driver_sql((SQL_DIR / "load.sql").read_text(encoding="utf-8"))
    with engine.connect() as conn:
        for tabela in ("dim_tempo", "dim_favorecido", "dim_orgao", "dim_classificacao", "fato_despesa"):
            n = conn.exec_driver_sql(f"SELECT count(*) FROM gold.{tabela}").scalar()
            log.info("gold.%-18s %d linhas", tabela, n)


if __name__ == "__main__":
    main()
