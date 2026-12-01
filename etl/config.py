import os
import psycopg2


def db_conn(connect_timeout: int = 15) -> "psycopg2.extensions.connection":
    """Conexao unica: a instancia PostgreSQL hospeda o OLTP simulado (schema oltp)
    e o Data Warehouse (schema dw), como no ambiente de aula."""
    return psycopg2.connect(
        host=os.environ.get("DW_DB_HOST", "postgres"),
        port=int(os.environ.get("DW_DB_PORT", 5432)),
        user=os.environ.get("DW_DB_USER", os.environ.get("POSTGRES_USER", "airflow")),
        password=os.environ.get("DW_DB_PASSWORD", os.environ.get("POSTGRES_PASSWORD", "")),
        dbname=os.environ.get("DW_DB_NAME", "dw_adventureworks"),
        connect_timeout=connect_timeout,
    )


def run_sql_file(conn, path: str, commit_every: int = 500) -> None:
    """Executa um arquivo .sql em blocos de comandos separados por ';',
    evitando carregar arquivos gigantes inteiros em uma unica transacao."""
    cur = conn.cursor()
    stmt_buf = []
    stmt_count = 0

    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            stripped = line.strip()
            if not stripped or stripped.startswith("--"):
                continue
            stmt_buf.append(line)
            if stripped.endswith(";"):
                sql_stmt = "".join(stmt_buf).strip()
                stmt_buf.clear()
                if sql_stmt:
                    cur.execute(sql_stmt)
                    stmt_count += 1
                    if commit_every and stmt_count % commit_every == 0:
                        conn.commit()

    restante = "".join(stmt_buf).strip()
    if restante:
        cur.execute(restante)

    conn.commit()


def fetch_all(cur, query: str, params=None):
    """Executa e retorna (colunas, linhas)."""
    cur.execute(query, params or ())
    cols = [d[0] for d in cur.description] if cur.description else []
    return cols, cur.fetchall()