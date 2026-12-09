"""Acesso ao Data Warehouse (Postgres) via Connection do Airflow."""
import io
from contextlib import contextmanager
from typing import Sequence

import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook

from imdb.config import DW_CONN_ID, SQL_DIR


@contextmanager
def dw_transaction():
    """Abre uma conexão e uma transação: commit no sucesso, rollback em erro.

    Cada carga da Silver/Gold roda inteira numa transação. Se a task falhar no
    meio, nada fica pela metade — o retry recomeça de um estado consistente.
    """
    conn = PostgresHook(postgres_conn_id=DW_CONN_ID).get_conn()
    try:
        with conn:  # commit/rollback automático
            with conn.cursor() as cur:
                yield cur
    finally:
        conn.close()


def copy_df(cur, df: pd.DataFrame, table: str, columns: Sequence[str]) -> int:
    """Carga em massa com COPY (muito mais rápido que INSERT linha a linha)."""
    if df.empty:
        return 0
    buf = io.StringIO()
    df[list(columns)].to_csv(buf, index=False, header=False, na_rep="")
    buf.seek(0)
    cur.copy_expert(
        f"COPY {table} ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv, NULL '')",
        buf,
    )
    return len(df)


def run_sql_file(cur, relative_path: str, params: dict | None = None) -> None:
    sql = (SQL_DIR / relative_path).read_text(encoding="utf-8")
    cur.execute(sql, params or {})


def ensure_schema() -> None:
    """DDL idempotente (CREATE ... IF NOT EXISTS) — seguro rodar a cada execução."""
    with dw_transaction() as cur:
        run_sql_file(cur, "schema.sql")
