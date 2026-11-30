SELECT setseed(0.42);

TRUNCATE oltp.SalesOrderDetail, oltp.SalesOrderHeader, oltp.Customer,
         oltp.Product, oltp.ProductSubcategory, oltp.ProductCategory,
         oltp.SalesPerson, oltp.SalesTerritory RESTART IDENTITY;

INSERT INTO oltp.SalesTerritory (TerritoryID, Name, CountryRegion, SalesYTD, CostYTD, ModifiedDate) VALUES
    (1, 'US-East',  'United States', 0, 0, now() - interval '3 days'),
    (2, 'US-West',  'United States', 0, 0, now() - interval '3 days'),
    (3, 'Canada',   'Canada',        0, 0, now() - interval '4 days'),
    (4, 'UK',       'United Kingdom',0, 0, now() - interval '5 days'),
    (5, 'France',   'France',        0, 0, now() - interval '6 days');

INSERT INTO oltp.SalesPerson (BusinessEntityID, TerritoryID, JobTitle, LoginName, SalesQuota, Bonus, CommissionPct, ModifiedDate) VALUES
    (1, 1, 'Sales Representative', 'ADAM2',   1000000, 50000, 0.03, now() - interval '2 days'),
    (2, 1, 'Sales Representative', 'BARB1',   800000, 40000, 0.03, now() - interval '2 days'),
    (3, 2, 'Sales Representative', 'CARL3',  1200000, 60000, 0.04, now() - interval '7 days'),
    (4, 2, 'Sales Representative', 'DANA5',   900000, 45000, 0.03, now() - interval '8 days'),
    (5, 3, 'Sales Representative', 'EDDI7',   600000, 30000, 0.02, now() - interval '9 days'),
    (6, 4, 'Sales Representative', 'FIONA2',  750000, 37500, 0.03, now() - interval '10 days'),
    (7, 4, 'Sales Manager',        'GERALD8', 950000, 47500, 0.05, now() - interval '11 days'),
    (8, 5, 'Sales Representative', 'HELENA4', 650000, 32500, 0.03, now() - interval '12 days');

INSERT INTO oltp.Customer (CustomerID, PersonName, StoreName, TerritoryID, AccountNumber, ModifiedDate)
SELECT i,
       CASE WHEN i % 2 = 1 THEN 'Cliente Pessoa ' || lpad(i::text, 3, '0') END,
       CASE WHEN i % 2 = 0 THEN 'Loja Bicicletaria ' || lpad((i/2)::text, 2, '0') END,
       (i % 5) + 1,
       'AW' || lpad((i + 900)::text, 7, '0'),
       now() - ((i * 3) % 60) * interval '1 day'
FROM generate_series(1, 60) AS i;

INSERT INTO oltp.ProductCategory (ProductCategoryID, Name, ModifiedDate) VALUES
    (1, 'Bikes',      now() - interval '30 days'),
    (2, 'Components', now() - interval '30 days'),
    (3, 'Clothing',   now() - interval '30 days'),
    (4, 'Accessories',now() - interval '30 days');

INSERT INTO oltp.ProductSubcategory (ProductSubcategoryID, Name, ProductCategoryID, ModifiedDate) VALUES
    (1,  'Road Bikes',     1, now() - interval '29 days'),
    (2,  'Mountain Bikes', 1, now() - interval '29 days'),
    (3,  'Touring Bikes',  1, now() - interval '29 days'),
    (4,  'Pedals',         2, now() - interval '28 days'),
    (5,  'Brakes',         2, now() - interval '28 days'),
    (6,  'Cranksets',      2, now() - interval '28 days'),
    (7,  'Frames',         2, now() - interval '28 days'),
    (8,  'Socks',          3, now() - interval '27 days'),
    (9,  'Shorts',         3, now() - interval '27 days'),
    (10, 'Jerseys',        3, now() - interval '27 days'),
    (11, 'Gloves',         3, now() - interval '26 days'),
    (12, 'Helmets',        4, now() - interval '25 days'),
    (13, 'Water Bottles',  4, now() - interval '25 days');

INSERT INTO oltp.Product (ProductID, ProductNumber, Name, Color, StandardCost, ListPrice, SubcategoryID, ModifiedDate)
SELECT 100 + s.ProductSubcategoryID * 4 + v,
       'AW-' || lpad((100 + s.ProductSubcategoryID * 4 + v)::text, 5, '0'),
       s.Name || ' - Var' || (v + 1),
       (ARRAY['Red','Blue','Black','Silver','Yellow'])[1 + ((s.ProductSubcategoryID + v) % 5)],
       ROUND((20 + random() * 780)::numeric, 4),
       NULL,
       s.ProductSubcategoryID,
       now() - (((s.ProductSubcategoryID * 3 + v) % 40)) * interval '1 day'
FROM oltp.ProductSubcategory s
CROSS JOIN LATERAL generate_series(1, 4) AS v(v);

UPDATE oltp.Product p SET ListPrice = ROUND((p.StandardCost * (1.3 + random() * 0.9))::numeric, 4);

WITH orders AS (
    SELECT row_number() OVER (ORDER BY mc.m, k.k) - 1 AS i,
           make_date(2016, mc.m, least(28, floor(k.k * 31.0 / mc.n)::int + 1))::date
             + make_time(9, ((mc.m * 7 + k.k) % 8) * 5, 0) AS order_date
    FROM (VALUES (1,8),(2,10),(3,14),(4,18),(5,22),(6,26),(7,30),
                 (8,28),(9,24),(10,20),(11,16),(12,12)) AS mc(m, n)
    CROSS JOIN LATERAL generate_series(0, n - 1) AS k(k)
)
INSERT INTO oltp.SalesOrderHeader (SalesOrderID, OrderDate, Status, CustomerID, SalesPersonID, ModifiedDate)
SELECT 50000 + o.i,
       o.order_date,
       CASE WHEN random() < 0.9 THEN 5 ELSE (ARRAY[1,2,3])[1 + floor(random()*3)::int] END,
       c.CustomerID,
       sp.BusinessEntityID,
       o.order_date + interval '1 hour'
FROM orders o
JOIN oltp.Customer c ON c.CustomerID = ((o.i % 60) + 1)
CROSS JOIN LATERAL (
    SELECT BusinessEntityID FROM oltp.SalesPerson
    WHERE TerritoryID = c.TerritoryID ORDER BY random() LIMIT 1) sp;

WITH header_seq AS (
    SELECT h.SalesOrderID,
           ((h.SalesOrderID * 2654435761) % 4) + 1 AS n_items
    FROM oltp.SalesOrderHeader h
),
prod_rank AS (
    SELECT ProductID, ListPrice,
           row_number() OVER (ORDER BY ProductID) - 1 AS rnk,
           count(*) OVER () AS total
    FROM oltp.Product
)
INSERT INTO oltp.SalesOrderDetail (SalesOrderID, SalesOrderDetailID, ProductID, OrderQty, UnitPrice, LineTotal, ModifiedDate)
SELECT hs.SalesOrderID,
       100000 + row_number() OVER (),
       p.ProductID,
       ((hs.SalesOrderID * 31 + j.n) % 5) + 1 AS OrderQty,
       ROUND((p.ListPrice * (0.70 + (((hs.SalesOrderID*3) + j.n) % 26)/100.0))::numeric, 4) AS UnitPrice,
       NULL,
       h.ModifiedDate
FROM header_seq hs
JOIN oltp.SalesOrderHeader h ON h.SalesOrderID = hs.SalesOrderID
CROSS JOIN LATERAL generate_series(1, hs.n_items) j(n)
JOIN prod_rank p ON p.rnk = ((hs.SalesOrderID * 7 + j.n * 3) % p.total);

UPDATE oltp.SalesOrderDetail d
SET LineTotal = ROUND(d.UnitPrice * d.OrderQty, 4)
FROM oltp.SalesOrderHeader h WHERE h.SalesOrderID = d.SalesOrderID;

ANALYZE oltp.SalesOrderHeader;
ANALYZE oltp.SalesOrderDetail;