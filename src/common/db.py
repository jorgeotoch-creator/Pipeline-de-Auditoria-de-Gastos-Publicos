"""Conexão com o warehouse (banco gastos_publicos) usando as variáveis do .env."""
import os
from urllib.parse import quote_plus

from sqlalchemy import create_engine


def get_engine(dbname: str | None = None):
    user = os.environ["POSTGRES_USER"]
    password = quote_plus(os.environ["POSTGRES_PASSWORD"])
    host = os.getenv("POSTGRES_HOST", "postgres")
    port = os.getenv("POSTGRES_PORT", "5432")
    dbname = dbname or "gastos_publicos"
    return create_engine(f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{dbname}")
