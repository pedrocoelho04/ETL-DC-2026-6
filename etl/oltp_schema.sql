CREATE SCHEMA IF NOT EXISTS oltp;


CREATE TABLE IF NOT EXISTS oltp.SalesTerritory (
    TerritoryID   INT PRIMARY KEY,
    Name          VARCHAR(50)  NOT NULL,
    CountryRegion VARCHAR(50),
    SalesYTD      NUMERIC(12,2) DEFAULT 0,
    CostYTD       NUMERIC(12,2) DEFAULT 0,
    ModifiedDate  TIMESTAMP   NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS oltp.SalesPerson (
    BusinessEntityID INT PRIMARY KEY,
    TerritoryID      INT REFERENCES oltp.SalesTerritory(TerritoryID),
    JobTitle         VARCHAR(50),
    LoginName        VARCHAR(128),
    SalesQuota       NUMERIC(12,2) DEFAULT 0,
    Bonus            NUMERIC(12,2) DEFAULT 0,
    CommissionPct    NUMERIC(4,3)  DEFAULT 0,
    ModifiedDate     TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS oltp.Customer (
    CustomerID    INT PRIMARY KEY,
    PersonName    VARCHAR(80),
    StoreName     VARCHAR(50),
    TerritoryID   INT REFERENCES oltp.SalesTerritory(TerritoryID),
    AccountNumber VARCHAR(25),
    ModifiedDate  TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS oltp.ProductCategory (
    ProductCategoryID INT PRIMARY KEY,
    Name              VARCHAR(50) NOT NULL,
    ModifiedDate      TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS oltp.ProductSubcategory (
    ProductSubcategoryID INT PRIMARY KEY,
    Name                   VARCHAR(50) NOT NULL,
    ProductCategoryID      INT REFERENCES oltp.ProductCategory(ProductCategoryID),
    ModifiedDate           TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS oltp.Product (
    ProductID     INT PRIMARY KEY,
    ProductNumber VARCHAR(25),
    Name          VARCHAR(50)  NOT NULL,
    Color         VARCHAR(15),
    StandardCost  NUMERIC(12,4),
    ListPrice     NUMERIC(12,4),
    SubcategoryID INT REFERENCES oltp.ProductSubcategory(ProductSubcategoryID),
    ModifiedDate  TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS oltp.SalesOrderHeader (
    SalesOrderID   INT PRIMARY KEY,
    OrderDate      TIMESTAMP NOT NULL,
    Status         SMALLINT  NOT NULL DEFAULT 1,
    CustomerID     INT REFERENCES oltp.Customer(CustomerID),
    SalesPersonID  INT REFERENCES oltp.SalesPerson(BusinessEntityID),
    ModifiedDate   TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS oltp.SalesOrderDetail (
    SalesOrderID       INT  NOT NULL REFERENCES oltp.SalesOrderHeader(SalesOrderID),
    SalesOrderDetailID INT  NOT NULL,
    ProductID          INT  NOT NULL REFERENCES oltp.Product(ProductID),
    OrderQty           SMALLINT NOT NULL CHECK (OrderQty > 0),
    UnitPrice          NUMERIC(12,4) NOT NULL,
    LineTotal          NUMERIC(14,4),
    ModifiedDate       TIMESTAMP NOT NULL DEFAULT now(),
    PRIMARY KEY (SalesOrderID, SalesOrderDetailID)
);

CREATE INDEX IF NOT EXISTS idx_oltp_header_mod   ON oltp.SalesOrderHeader  (ModifiedDate);
CREATE INDEX IF NOT EXISTS idx_oltp_detail_mod   ON oltp.SalesOrderDetail  (ModifiedDate);
CREATE INDEX IF NOT EXISTS idx_oltp_customer_mod ON oltp.Customer          (ModifiedDate);
CREATE INDEX IF NOT EXISTS idx_oltp_sp_mod       ON oltp.SalesPerson       (ModifiedDate);
CREATE INDEX IF NOT EXISTS idx_oltp_product_mod  ON oltp.Product           (ModifiedDate);