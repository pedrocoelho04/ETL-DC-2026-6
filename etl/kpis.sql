DROP VIEW IF EXISTS dw.v_kpi_sales_by_month;
CREATE OR REPLACE VIEW dw.v_kpi_sales_by_month AS
SELECT d.Year, d.Quarter, d.Month, d.MonthName,
       SUM(f.LineTotal)  AS revenue,
       COUNT(*)          AS items_sold,
       SUM(f.OrderQty)   AS units_sold
FROM dw.fct_sales_order_detail f
JOIN dw.dim_date d ON d.DateKey = f.OrderDateKey
WHERE f.IsValid AND d.IsValid
GROUP BY d.Year, d.Quarter, d.Month, d.MonthName;

DROP VIEW IF EXISTS dw.v_kpi_top_products;
CREATE OR REPLACE VIEW dw.v_kpi_top_products AS
SELECT p.ProductName, p.Color, p.ListPrice,
       SUM(f.LineTotal)  AS revenue,
       SUM(f.OrderQty)   AS units_sold,
       COUNT(*)          AS times_ordered
FROM dw.fct_sales_order_detail f
JOIN dw.dim_product p ON p.ProductKey = f.ProductKey
WHERE f.IsValid AND p.IsValid
GROUP BY p.ProductName, p.Color, p.ListPrice;

DROP VIEW IF EXISTS dw.v_kpi_territory_performance;
CREATE OR REPLACE VIEW dw.v_kpi_territory_performance AS
SELECT t.Name  AS Territory, t.CountryRegion,
       SUM(f.LineTotal)   AS revenue,
       COUNT(DISTINCT f.SalesOrderID) AS orders_count,
       ROUND(AVG(f.LineTotal), 2)     AS avg_order_line
FROM dw.fct_sales_order_detail f
JOIN dw.dim_territory t ON t.TerritoryKey = f.TerritoryKey
WHERE f.IsValid AND t.IsValid
GROUP BY t.Name, t.CountryRegion;

DROP VIEW IF EXISTS dw.v_kpi_salesperson_performance;
CREATE OR REPLACE VIEW dw.v_kpi_salesperson_performance AS
SELECT s.LoginName, s.JobTitle,
       SUM(f.LineTotal)   AS revenue,
       COUNT(DISTINCT f.SalesOrderID) AS orders_count,
       ROUND(AVG(f.LineTotal), 2)     AS avg_order_line
FROM dw.fct_sales_order_detail f
JOIN dw.dim_salesperson s ON s.SalesPersonKey = f.SalesPersonKey
WHERE f.IsValid AND s.IsValid
GROUP BY s.LoginName, s.JobTitle;

DROP VIEW IF EXISTS dw.v_kpi_customer_value;
CREATE OR REPLACE VIEW dw.v_kpi_customer_value AS
SELECT c.CustomerID, COALESCE(c.StoreName, c.PersonName) AS Customer,
       SUM(f.LineTotal)   AS revenue,
       COUNT(DISTINCT f.SalesOrderID) AS orders_count,
       ROUND(AVG(f.LineTotal), 2)     AS avg_order_line,
       MAX(d.FullDate)    AS last_purchase_date
FROM dw.fct_sales_order_detail f
JOIN dw.dim_customer c ON c.CustomerKey = f.CustomerKey
JOIN dw.dim_date d     ON d.DateKey = f.OrderDateKey
WHERE f.IsValid AND c.IsValid
GROUP BY c.CustomerID, COALESCE(c.StoreName, c.PersonName);

DROP VIEW IF EXISTS dw.v_kpi_profit_by_category;
CREATE OR REPLACE VIEW dw.v_kpi_profit_by_category AS
SELECT p.CategoryName,
       SUM(f.LineTotal)                    AS revenue,
       ROUND(SUM((f.UnitPrice - p.StandardCost) * f.OrderQty), 2) AS gross_profit,
       CASE WHEN SUM(f.LineTotal) > 0
            THEN ROUND(100.0 * SUM((f.UnitPrice - p.StandardCost) * f.OrderQty) / SUM(f.LineTotal), 2)
            ELSE 0 END                     AS margin_pct
FROM dw.fct_sales_order_detail f
JOIN dw.dim_product p ON p.ProductKey = f.ProductKey
WHERE f.IsValid AND p.IsValid
GROUP BY p.CategoryName;

DROP VIEW IF EXISTS dw.v_kpi_monthly_orders;
CREATE OR REPLACE VIEW dw.v_kpi_monthly_orders AS
SELECT d.Year, d.Month, d.MonthName,
       COUNT(DISTINCT f.SalesOrderID)  AS orders_count,
       SUM(f.LineTotal)                AS revenue,
       ROUND(AVG(f.LineTotal), 2)      AS avg_order_line
FROM dw.fct_sales_order_detail f
JOIN dw.dim_date d ON d.DateKey = f.OrderDateKey
WHERE f.IsValid AND d.IsValid
GROUP BY d.Year, d.Month, d.MonthName;

DROP VIEW IF EXISTS dw.v_kpi_weekday_pattern;
CREATE OR REPLACE VIEW dw.v_kpi_weekday_pattern AS
SELECT d.DayName,
       COUNT(*)                  AS items_sold,
       SUM(f.LineTotal)          AS revenue,
       ROUND(AVG(f.LineTotal), 2) AS avg_order_line
FROM dw.fct_sales_order_detail f
JOIN dw.dim_date d ON d.DateKey = f.OrderDateKey
WHERE f.IsValid AND d.IsValid
GROUP BY d.DayName;

DROP VIEW IF EXISTS dw.v_kpi_discount_impact;
CREATE OR REPLACE VIEW dw.v_kpi_discount_impact AS
SELECT p.ProductName,
       SUM(f.LineTotal)                                   AS revenue,
       ROUND(100.0 * AVG(f.UnitPrice / NULLIF(p.ListPrice, 0)), 2) AS avg_price_pct_of_list,
       ROUND(SUM((p.ListPrice - f.UnitPrice) * f.OrderQty), 2)     AS discount_value
FROM dw.fct_sales_order_detail f
JOIN dw.dim_product p ON p.ProductKey = f.ProductKey
WHERE f.IsValid AND p.IsValid
GROUP BY p.ProductName;

DROP VIEW IF EXISTS dw.v_kpi_repurchase_rate;
CREATE OR REPLACE VIEW dw.v_kpi_repurchase_rate AS
SELECT c.CustomerID, COALESCE(c.StoreName, c.PersonName) AS Customer,
       COUNT(DISTINCT f.SalesOrderID) AS orders_count,
       MIN(d.FullDate)                AS first_order_date,
       MAX(d.FullDate)                AS last_order_date,
       (MAX(d.FullDate) - MIN(d.FullDate)) AS days_between_orders
FROM dw.fct_sales_order_detail f
JOIN dw.dim_customer c ON c.CustomerKey = f.CustomerKey
JOIN dw.dim_date d     ON d.DateKey = f.OrderDateKey
WHERE f.IsValid AND c.IsValid
GROUP BY c.CustomerID, COALESCE(c.StoreName, c.PersonName);