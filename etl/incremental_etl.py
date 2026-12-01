import os
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Optional, Set

from config import db_conn, run_sql_file, fetch_all

ETL_DIR = os.path.dirname(os.path.abspath(__file__))
BATCH_SIZE = 2000


def _log(msg: str) -> None:
    print(f"[etl] {msg}", flush=True)


def _get_watermark(conn, source_table: str) -> Optional[datetime]:
    cur = conn.cursor()
    _, rows = fetch_all(
        cur, "SELECT watermark_armazenada FROM dw.etl_watermark WHERE source_table = %s",
        (source_table,),
    )
    return rows[0][0] if rows else None


def _set_watermark(conn, source_table: str, wm: Optional[datetime], rows: int) -> None:
    cur = conn.cursor()
    cur.execute(
        """INSERT INTO dw.etl_watermark (source_table, watermark_armazenada, rows_processadas, last_run_at)
           VALUES (%s, %s, %s, now())
           ON CONFLICT (source_table) DO UPDATE SET
               watermark_armazenada = EXCLUDED.watermark_armazenada,
               rows_processadas     = EXCLUDED.rows_processadas,
               last_run_at          = now()""",
        (source_table, wm, rows),
    )
    conn.commit()


def _exec_batches(cur, sql: str, params_list: list, batch_size: int = BATCH_SIZE) -> None:
    for i in range(0, len(params_list), batch_size):
        cur.executemany(sql, params_list[i:i + batch_size])


def _load_incremental(conn, source_table: str, dest_table: str, natural_key: str,
                      select_sql: str, dest_columns: list, batch_size: int = BATCH_SIZE):
    """Extrai da origem em lotes (fetchmany) e faz upsert em lotes (executemany)."""
    wm_prev = _get_watermark(conn, source_table)
    mode = ("COMPLETA (primeira execucao)" if wm_prev is None
            else f"INCREMENTAL (ModifiedDate > {wm_prev:%Y-%m-%d %H:%M})")
    _log(f"{source_table} -> dw.{dest_table}: extracao {mode} (lotes de {batch_size})")

    vals = "(" + ", ".join(["%s"] * len(dest_columns)) + ")"
    update_cols = [c for c in dest_columns if c != natural_key]
    set_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols) + ", UpdateDate = now()"
    upsert_sql = (f"INSERT INTO dw.{dest_table} ({', '.join(dest_columns)}) VALUES {vals} "
                  f"ON CONFLICT ({natural_key}) DO UPDATE SET {set_clause}")

    new_wm = wm_prev
    total_rows = 0

    with conn.cursor() as read_cur, conn.cursor() as write_cur:
        read_cur.execute(select_sql, (wm_prev, wm_prev))
        while True:
            chunk = read_cur.fetchmany(batch_size)
            if not chunk:
                break

            batch_params = []
            for r in chunk:
                batch_params.append(tuple(r[:-1]))
                mod_date = r[-1]
                if mod_date is not None and (new_wm is None or mod_date > new_wm):
                    new_wm = mod_date

            write_cur.executemany(upsert_sql, batch_params)
            conn.commit()
            total_rows += len(chunk)
            _log(f"{source_table}: {total_rows} linhas processadas ate agora...")

    _set_watermark(conn, source_table, new_wm, total_rows)
    if total_rows:
        _log(f"{source_table}: {total_rows} linhas carregadas; watermark -> {new_wm:%Y-%m-%d %H:%M}")
    else:
        _log(f"{source_table}: 0 novas linhas (carga incremental sem alteracao)")
    return total_rows, new_wm


def task_seed_oltp():
    """Cria o esquema OLTP e popula com dados simulados do AdventureWorks."""
    conn = db_conn()
    try:
        _log("Iniciando oltp_schema.sql...")
        run_sql_file(conn, os.path.join(ETL_DIR, "oltp_schema.sql"))
        conn.commit()
        _log("oltp_schema.sql concluido. Iniciando seed_data.sql...")
        run_sql_file(conn, os.path.join(ETL_DIR, "seed_data.sql"))
        conn.commit()
        _log("seed_data.sql concluido.")

        cur = conn.cursor()
        for t in ("SalesTerritory", "SalesPerson", "Customer", "ProductCategory",
                  "ProductSubcategory", "Product", "SalesOrderHeader", "SalesOrderDetail"):
            _, rows = fetch_all(cur, f"SELECT count(*) FROM oltp.{t}")
            _log(f"oltp.{t}: {rows[0][0]} linhas")
    finally:
        conn.close()


def task_create_dw_schema():
    """Cria o modelo estrela (tables dw) - rebuild limpo."""
    conn = db_conn()
    try:
        run_sql_file(conn, os.path.join(ETL_DIR, "dw_schema.sql"))
        conn.commit()
        _log("Schema do Data Warehouse criado (star schema).")
    finally:
        conn.close()


def task_load_territory():
    conn = db_conn()
    try:
        _load_incremental(
            conn, "oltp.SalesTerritory", "dim_territory", "TerritoryID",
            """SELECT TerritoryID, Name, CountryRegion, TRUE, ModifiedDate
               FROM oltp.SalesTerritory
               WHERE (%s IS NULL OR ModifiedDate > %s)""",
            ["TerritoryID", "Name", "CountryRegion", "IsValid"],
        )
    finally:
        conn.close()


def task_load_subcategory():
    conn = db_conn()
    try:
        _load_incremental(
            conn, "oltp.ProductSubcategory", "dim_product_subcategory", "ProductSubcategoryID",
            """SELECT s.ProductSubcategoryID, s.Name, c.Name, TRUE, s.ModifiedDate
               FROM oltp.ProductSubcategory s
               JOIN oltp.ProductCategory c ON c.ProductCategoryID = s.ProductCategoryID
               WHERE (%s IS NULL OR s.ModifiedDate > %s)""",
            ["ProductSubcategoryID", "Name", "CategoryName", "IsValid"],
        )
    finally:
        conn.close()


def task_load_product():
    conn = db_conn()
    try:
        _load_incremental(
            conn, "oltp.Product", "dim_product", "ProductID",
            """SELECT p.ProductID, p.ProductNumber, p.Name, p.Color, p.StandardCost,
                     p.ListPrice, s.SubcategoryKey, s.CategoryName, TRUE, p.ModifiedDate
               FROM oltp.Product p
               LEFT JOIN dw.dim_product_subcategory s ON s.ProductSubcategoryID = p.SubcategoryID
               WHERE (%s IS NULL OR p.ModifiedDate > %s)""",
            ["ProductID", "ProductNumber", "ProductName", "Color", "StandardCost",
             "ListPrice", "SubcategoryKey", "CategoryName", "IsValid"],
        )
    finally:
        conn.close()


def task_load_customer():
    conn = db_conn()
    try:
        _load_incremental(
            conn, "oltp.Customer", "dim_customer", "CustomerID",
            """SELECT c.CustomerID, c.PersonName, c.StoreName, t.TerritoryKey, TRUE, c.ModifiedDate
               FROM oltp.Customer c
               LEFT JOIN dw.dim_territory t ON t.TerritoryID = c.TerritoryID
               WHERE (%s IS NULL OR c.ModifiedDate > %s)""",
            ["CustomerID", "PersonName", "StoreName", "TerritoryKey", "IsValid"],
        )
    finally:
        conn.close()


def task_load_salesperson():
    conn = db_conn()
    try:
        _load_incremental(
            conn, "oltp.SalesPerson", "dim_salesperson", "BusinessEntityID",
            """SELECT sp.BusinessEntityID, sp.JobTitle, sp.LoginName, t.TerritoryKey, TRUE, sp.ModifiedDate
               FROM oltp.SalesPerson sp
               LEFT JOIN dw.dim_territory t ON t.TerritoryID = sp.TerritoryID
               WHERE (%s IS NULL OR sp.ModifiedDate > %s)""",
            ["BusinessEntityID", "JobTitle", "LoginName", "TerritoryKey", "IsValid"],
        )
    finally:
        conn.close()


def task_load_dim_date():
    """Calendario dim_date: gera o intervalo de datas dos pedidos (idempotente)."""
    conn = db_conn()
    try:
        cur = conn.cursor()
        _, rows = fetch_all(cur, "SELECT MIN(OrderDate), MAX(OrderDate) FROM oltp.SalesOrderHeader")
        if not rows[0][0]:
            _log("dim_date: sem pedidos na origem; nada a fazer.")
            return
        dmin, dmax = rows[0]
        sql_gen = f"""
            SELECT to_char(d, 'YYYYMMDD')::int, d,
                   EXTRACT(YEAR FROM d)::smallint,
                   ((EXTRACT(MONTH FROM d)::int - 1) / 3 + 1)::smallint,
                   EXTRACT(MONTH FROM d)::smallint,
                   EXTRACT(WEEK FROM d)::smallint,
                   EXTRACT(DAY FROM d)::smallint,
                   to_char(d, 'Day'), to_char(d, 'Month'),
                   EXTRACT(DOW FROM d) IN (0, 6), TRUE
            FROM generate_series('{dmin:%Y-%m-%d}'::date - interval '1 year',
                                '{dmax:%Y-%m-%d}'::date + interval '1 day', '1 day') d"""
        cols = ["DateKey", "FullDate", "Year", "Quarter", "Month", "WeekOfYear",
                "DayOfMonth", "DayName", "MonthName", "IsWeekend", "IsValid"]
        vals = "(" + ", ".join(["%s"] * len(cols)) + ")"
        upsert = (f"INSERT INTO dw.dim_date ({', '.join(cols)}) VALUES {vals} "
                  f"ON CONFLICT (FullDate) DO UPDATE SET UpdateDate = now()")

        all_dates = fetch_all(cur, sql_gen)[1]
        _exec_batches(cur, upsert, all_dates)
        conn.commit()
        _log(f"dim_date: {len(all_dates)} datas no calendario (intervalo completo).")
    finally:
        conn.close()


_DIM_SPECS = {
    "customer": dict(
        nat="CustomerID", key="CustomerKey",
        src="""SELECT c.CustomerID, c.PersonName, c.StoreName, t.TerritoryKey
               FROM oltp.Customer c
               LEFT JOIN dw.dim_territory t ON t.TerritoryID = c.TerritoryID
               WHERE c.CustomerID = %s""",
        ins="INSERT INTO dw.dim_customer (CustomerID, PersonName, StoreName, TerritoryKey) VALUES (%s,%s,%s,%s)",
    ),
    "salesperson": dict(
        nat="BusinessEntityID", key="SalesPersonKey",
        src="""SELECT sp.BusinessEntityID, sp.JobTitle, sp.LoginName, t.TerritoryKey
               FROM oltp.SalesPerson sp
               LEFT JOIN dw.dim_territory t ON t.TerritoryID = sp.TerritoryID
               WHERE sp.BusinessEntityID = %s""",
        ins="INSERT INTO dw.dim_salesperson (BusinessEntityID, JobTitle, LoginName, TerritoryKey) VALUES (%s,%s,%s,%s)",
    ),
    "product": dict(
        nat="ProductID", key="ProductKey",
        src="""SELECT p.ProductID, p.ProductNumber, p.Name, p.Color, p.StandardCost, p.ListPrice,
                     s.SubcategoryKey, s.CategoryName
               FROM oltp.Product p
               LEFT JOIN dw.dim_product_subcategory s ON s.ProductSubcategoryID = p.SubcategoryID
               WHERE p.ProductID = %s""",
        ins="INSERT INTO dw.dim_product (ProductID, ProductNumber, ProductName, Color, StandardCost,"
            " ListPrice, SubcategoryKey, CategoryName) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
    ),
    "territory": dict(
        nat="TerritoryID", key="TerritoryKey",
        src="SELECT TerritoryID, Name, CountryRegion FROM oltp.SalesTerritory WHERE TerritoryID = %s",
        ins="INSERT INTO dw.dim_territory (TerritoryID, Name, CountryRegion) VALUES (%s,%s,%s)",
    ),
}


def _ensure_dims(conn, kind: str, natural_ids: Set[int]) -> dict:
    """Garante que cada chave natural exista na dimensao; retorna {nat_id: surrogate}."""
    cur = conn.cursor()
    spec = _DIM_SPECS[kind]
    if not natural_ids:
        return {}

    mapping = {}
    id_list = sorted(natural_ids)
    for i in range(0, len(id_list), BATCH_SIZE):
        sub_ids = id_list[i:i + BATCH_SIZE]
        in_list = ",".join(["%s"] * len(sub_ids))
        _, rows = fetch_all(
            cur,
            f"SELECT {spec['nat']}, {spec['key']} FROM dw.dim_{kind} WHERE {spec['nat']} IN ({in_list})",
            tuple(sub_ids),
        )
        mapping.update(dict(rows))

    missing = sorted(natural_ids - set(mapping))
    for nid in missing:
        _, srows = fetch_all(cur, spec["src"], (nid,))
        if not srows:
            _log(f"aviso: {kind} {nid} nao existe na origem; ignorado")
            continue
        cur.execute(spec["ins"], srows[0])
        _, krow = fetch_all(cur, f"SELECT {spec['key']} FROM dw.dim_{kind} WHERE {spec['nat']} = %s", (nid,))
        mapping[nid] = krow[0][0] if krow else None

    if missing:
        conn.commit()
    return mapping


def task_load_fact_sales():
    """Carga incremental do fato fct_sales_order_detail em lotes."""
    conn = db_conn()
    try:
        wm_prev = _get_watermark(conn, "oltp.SalesOrderDetail")
        mode = ("COMPLETA (primeira execucao)" if wm_prev is None
                else f"INCREMENTAL (ModifiedDate > {wm_prev:%Y-%m-%d %H:%M})")
        _log(f"oltp.SalesOrderDetail -> dw.fct_sales_order_detail: extracao {mode} (lotes de {BATCH_SIZE})")

        select_fact_sql = """
            SELECT d.SalesOrderDetailID, d.SalesOrderID, d.ProductID, h.CustomerID, h.SalesPersonID,
                   c.TerritoryID AS cust_territory_id, sp.TerritoryID AS sp_territory_id,
                   h.OrderDate, d.OrderQty, d.UnitPrice, d.LineTotal, d.ModifiedDate
            FROM oltp.SalesOrderDetail d
            JOIN oltp.SalesOrderHeader h ON h.SalesOrderID = d.SalesOrderID
            LEFT JOIN oltp.Customer c    ON c.CustomerID = h.CustomerID
            LEFT JOIN oltp.SalesPerson sp ON sp.BusinessEntityID = h.SalesPersonID
            WHERE (%s IS NULL OR d.ModifiedDate > %s)
        """

        vals = "(" + ", ".join(["%s"] * 10) + ")"
        upsert = (
            "INSERT INTO dw.fct_sales_order_detail "
            "(OrderDateKey, CustomerKey, ProductKey, SalesPersonKey, TerritoryKey,"
            " SalesOrderDetailID, SalesOrderID, OrderQty, UnitPrice, LineTotal)"
            f" VALUES {vals}"
            " ON CONFLICT (SalesOrderDetailID) DO UPDATE SET"
            "  OrderDateKey=EXCLUDED.OrderDateKey, CustomerKey=EXCLUDED.CustomerKey,"
            "  ProductKey=EXCLUDED.ProductKey, SalesPersonKey=EXCLUDED.SalesPersonKey,"
            "  TerritoryKey=EXCLUDED.TerritoryKey, OrderQty=EXCLUDED.OrderQty,"
            "  UnitPrice=EXCLUDED.UnitPrice, LineTotal=EXCLUDED.LineTotal,"
            "  IsValid=TRUE, UpdateDate=now()"
        )

        new_wm = wm_prev
        n = skipped = total_extracted = 0

        with conn.cursor() as read_cur, conn.cursor() as write_cur:
            read_cur.execute(select_fact_sql, (wm_prev, wm_prev))
            while True:
                chunk = read_cur.fetchmany(BATCH_SIZE)
                if not chunk:
                    break

                total_extracted += len(chunk)
                terr_ids = {r[5] for r in chunk if r[5]} | {r[6] for r in chunk if r[6]}
                terr_map = _ensure_dims(conn, "territory", terr_ids)
                cust_map = _ensure_dims(conn, "customer", {r[3] for r in chunk if r[3]})
                sp_map = _ensure_dims(conn, "salesperson", {r[4] for r in chunk if r[4]})
                prod_map = _ensure_dims(conn, "product", {r[2] for r in chunk})

                batch_params = []
                for (detail_id, order_id, prod_id, cust_id, sp_id, terr_cust_id, terr_sp_id,
                     order_date, qty, price, total, mod) in chunk:
                    cust_key = cust_map.get(cust_id)
                    sp_key = sp_map.get(sp_id)
                    prod_key = prod_map.get(prod_id)
                    terr_key = (terr_map.get(terr_cust_id) if terr_cust_id else None) \
                               or (terr_map.get(terr_sp_id) if terr_sp_id else None)
                    if None in (cust_key, sp_key, prod_key, terr_key):
                        skipped += 1
                        continue

                    date_key = int(order_date.strftime("%Y%m%d"))
                    batch_params.append((
                        date_key, cust_key, prod_key, sp_key, terr_key,
                        detail_id, order_id, qty, price, total
                    ))
                    if mod is not None and (new_wm is None or mod > new_wm):
                        new_wm = mod

                if batch_params:
                    write_cur.executemany(upsert, batch_params)
                    conn.commit()
                    n += len(batch_params)

                _log(f"fato: {n} linhas carregadas ({total_extracted} extraidas ate agora)...")

        _set_watermark(conn, "oltp.SalesOrderDetail", new_wm, n)
        if skipped:
            _log(f"fato: {skipped} detalhes ignorados (dimensao ausente)")
        if total_extracted:
            _log(f"fato: {n} linhas carregadas; watermark -> {new_wm:%Y-%m-%d %H:%M}")
        else:
            _log("fato: 0 novas linhas (carga incremental sem alteracao)")
    finally:
        conn.close()


_KPI_VIEWS = ("v_kpi_sales_by_month", "v_kpi_top_products", "v_kpi_territory_performance",
              "v_kpi_salesperson_performance", "v_kpi_customer_value", "v_kpi_profit_by_category",
              "v_kpi_monthly_orders", "v_kpi_weekday_pattern", "v_kpi_discount_impact",
              "v_kpi_repurchase_rate")


def task_refresh_kpis():
    """Cria/atualiza as views dos 10 KPIs (kpis.sql) e valida sua execucao."""
    conn = db_conn()
    try:
        run_sql_file(conn, os.path.join(ETL_DIR, "kpis.sql"))
        conn.commit()
        cur = conn.cursor()
        for v in _KPI_VIEWS:
            _, rows = fetch_all(cur, f"SELECT count(*) FROM dw.{v}")
            _log(f"{v}: {rows[0][0]} linhas")
    finally:
        conn.close()


def task_simulate_new_sales():
    """Simula a chegada de NOVOS pedidos/vendas no sistema OLTP de origem."""
    conn = db_conn()
    try:
        cur = conn.cursor()
        now_ts = datetime.now().replace(microsecond=0)

        new_customers = []
        for i in range(2):
            cid = 1000 + i
            cur.execute("SELECT count(*) FROM oltp.Customer WHERE CustomerID=%s", (cid,))
            if cur.fetchone()[0] == 0:
                kind = "Loja Bicicletaria Nova %d" % (i + 1) if i == 0 else "Cliente Pessoa Nova %d" % (i + 1)
                store = kind if i == 0 else None
                person = kind if i == 1 else None
                cur.execute(
                    "INSERT INTO oltp.Customer (CustomerID, PersonName, StoreName, TerritoryID, AccountNumber, ModifiedDate)"
                    " VALUES (%s,%s,%s,%s,%s,%s)",
                    (cid, person, store, 1 + i % 5, "AW-NEW-%04d" % cid, now_ts))
                new_customers.append(cid)

        new_products = []
        for i in range(3):
            pid = 900 + i
            cur.execute("SELECT count(*) FROM oltp.Product WHERE ProductID=%s", (pid,))
            if cur.fetchone()[0] == 0:
                cur.execute(
                    "INSERT INTO oltp.Product (ProductID, ProductNumber, Name, Color, StandardCost, ListPrice, SubcategoryID, ModifiedDate)"
                    " VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                    (pid, "AW-NEW-%05d" % pid, "Produto Novo %d" % (i + 1), "Green",
                     round(40 + i * 25, 4), round((40 + i * 25) * 1.6, 4), 1 + i, now_ts))
                new_products.append(pid)

        base_order = 60000
        sp_id, = fetch_all(cur,
                           "SELECT BusinessEntityID FROM oltp.SalesPerson ORDER BY BusinessEntityID LIMIT 1")[1][0]
        n_new_orders = 0
        for k in range(5):
            oid = base_order + k
            cur.execute("SELECT count(*) FROM oltp.SalesOrderHeader WHERE SalesOrderID=%s", (oid,))
            if cur.fetchone()[0] > 0:
                continue
            cust_id = new_customers[k % len(new_customers)] if new_customers else 1
            cur.execute(
                "INSERT INTO oltp.SalesOrderHeader (SalesOrderID, OrderDate, Status, CustomerID, SalesPersonID, ModifiedDate)"
                " VALUES (%s,%s,5,%s,%s,%s)",
                (oid, now_ts - timedelta(minutes=30), cust_id, sp_id, now_ts))
            n_new_orders += 1
            for j in range(1 + k % 3):
                pid = new_products[j % len(new_products)] if new_products else 104
                cur.execute("SELECT ListPrice FROM oltp.Product WHERE ProductID=%s", (pid,))
                list_price = cur.fetchone()[0]
                unit_price = round(list_price * Decimal("0.95"), 4)
                qty = 1 + j % 3
                line_total = round(unit_price * qty, 4)
                cur.execute(
                    "INSERT INTO oltp.SalesOrderDetail (SalesOrderID, SalesOrderDetailID, ProductID, OrderQty, UnitPrice, LineTotal, ModifiedDate)"
                    " VALUES (%s,%s,%s,%s,%s,%s,%s)",
                    (oid, 200000 + oid * 10 + j, pid, qty, unit_price, line_total, now_ts))

        conn.commit()
        _log(f"Origem OLTP: {len(new_customers)} novos clientes, {len(new_products)} novos produtos, "
             f"{n_new_orders} novos pedidos simulados (ModifiedDate={now_ts:%Y-%m-%d %H:%M}).")
    finally:
        conn.close()


def task_report_watermarks():
    """Imprime o estado dos watermarks e contagens do DW."""
    conn = db_conn()
    try:
        cur = conn.cursor()
        _log("=== Watermarks da carga incremental ===")
        _, rows = fetch_all(
            cur, "SELECT source_table, watermark_armazenada, rows_processadas, last_run_at"
                 " FROM dw.etl_watermark ORDER BY 1")
        for r in rows:
            wm = f"{r[1]:%Y-%m-%d %H:%M}" if r[1] else "(vazio - aguarda 1a carga)"
            _log(f"  {r[0]:<28} wm={wm:<22} rows_ultima_execucao={r[2]:<5} last_run={r[3]:%Y-%m-%d %H:%M}")
        _log("=== Contagens do Data Warehouse ===")
        for t in ("dim_territory", "dim_product_subcategory", "dim_product", "dim_customer",
                  "dim_salesperson", "dim_date", "fct_sales_order_detail"):
            _, c = fetch_all(cur, f"SELECT count(*) FROM dw.{t}")
            _log(f"  dw.{t}: {c[0][0]} linhas")
    finally:
        conn.close()


def task_report_kpis():
    """Imprime os resultados dos 10 KPIs."""
    conn = db_conn()
    try:
        cur = conn.cursor()
        reports = [
            ("KPI-01 Receita mensal", "SELECT MonthName, revenue FROM dw.v_kpi_sales_by_month ORDER BY Year, Month"),
            ("KPI-02 Top produtos (top 5)", "SELECT ProductName, revenue FROM dw.v_kpi_top_products ORDER BY revenue DESC LIMIT 5"),
            ("KPI-03 Territorios", "SELECT Territory, revenue, orders_count FROM dw.v_kpi_territory_performance ORDER BY revenue DESC"),
            ("KPI-04 Vendedores (top 5)", "SELECT LoginName, revenue, orders_count FROM dw.v_kpi_salesperson_performance ORDER BY revenue DESC LIMIT 5"),
            ("KPI-05 Top clientes (top 5)",
             "SELECT Customer, revenue, orders_count FROM dw.v_kpi_customer_value ORDER BY revenue DESC LIMIT 5"),
            ("KPI-06 Lucro por categoria", "SELECT CategoryName, revenue, gross_profit, margin_pct FROM dw.v_kpi_profit_by_category ORDER BY revenue DESC"),
            ("KPI-07 Pedidos mensais (ano corrente)", "SELECT MonthName, orders_count, avg_order_line FROM dw.v_kpi_monthly_orders WHERE Year=(SELECT MAX(Year) FROM dw.v_kpi_monthly_orders)"),
            ("KPI-08 Padrao por dia da semana", "SELECT DayName, items_sold, revenue FROM dw.v_kpi_weekday_pattern ORDER BY revenue DESC"),
            ("KPI-09 Descontos (top 5)", "SELECT ProductName, avg_price_pct_of_list, discount_value FROM dw.v_kpi_discount_impact ORDER BY discount_value DESC LIMIT 5"),
            ("KPI-10 Recompra", "SELECT Customer, orders_count, days_between_orders FROM dw.v_kpi_repurchase_rate WHERE orders_count > 1 ORDER BY orders_count DESC LIMIT 8"),
        ]
        for title, sql in reports:
            _log(f"=== {title} ===")
            cols, rows = fetch_all(cur, sql)
            if not rows:
                _log("  (sem dados)")
                continue
            widths = [max(len(c), max(len(str(r[i])) for r in rows)) for i, c in enumerate(cols)]
            _log("  " + " | ".join(c.ljust(w) for c, w in zip(cols, widths)))
            for r in rows:
                _log("  " + " | ".join(str(v).ljust(w) for v, w in zip(r, widths)))
    finally:
        conn.close()