import os

import psycopg2


def db_conn() -> "psycopg2.extensions.connection":
    """Conexao unica: a instancia PostgreSQL hospeda o OLTP simulado (schema oltp)
    e o Data Warehouse (schema dw), como no ambiente de aula."""
    return psycopg2.connect(
        host=os.environ.get("DW_DB_HOST", "postgres"),
        port=int(os.environ.get("DW_DB_PORT", 5432)),
        user=os.environ.get("DW_DB_USER", os.environ.get("POSTGRES_USER", "airflow")),
        password=os.environ.get("DW_DB_PASSWORD", os.environ.get("POSTGRES_PASSWORD", "")),
        dbname=os.environ.get("DW_DB_NAME", "dw_adventureworks"),
    )


def run_sql_file(conn, path: str) -> None:
    """Executa um arquivo .sql inteiro (scripts de schema/seed)."""
    with open(path, "r", encoding="utf-8") as f:
        sql = f.read()
    cur = conn.cursor()
    cur.execute(sql)
    conn.commit()


def fetch_all(cur, query: str, params=None):
    """Executa e retorna (colunas, linhas)."""
    cur.execute(query, params or ())
    cols = [d[0] for d in cur.description] if cur.description else []
    return cols, cur.fetchall()