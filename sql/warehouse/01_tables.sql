-- Warehouse: etl (control), stg (landing for each run's changes), dw (star schema).
-- Runs inside the shop_dw database. Safe to re-run.

IF SCHEMA_ID('etl') IS NULL EXEC ('CREATE SCHEMA etl');
IF SCHEMA_ID('stg') IS NULL EXEC ('CREATE SCHEMA stg');
IF SCHEMA_ID('dw')  IS NULL EXEC ('CREATE SCHEMA dw');
GO

------------------------------------------------------------------------------
-- Control tables
------------------------------------------------------------------------------
IF OBJECT_ID('etl.watermark') IS NULL
CREATE TABLE etl.watermark (
    source_name  SYSNAME      NOT NULL CONSTRAINT pk_watermark PRIMARY KEY,
    last_lsn     BINARY(10)   NOT NULL,    -- highest source LSN already in the warehouse
    updated_at   DATETIME2(0) NOT NULL CONSTRAINT df_watermark_updated DEFAULT SYSUTCDATETIME()
);

IF OBJECT_ID('etl.load_log') IS NULL
CREATE TABLE etl.load_log (
    load_id             INT IDENTITY(1,1) CONSTRAINT pk_load_log PRIMARY KEY,
    mode                VARCHAR(10)   NOT NULL,   -- snapshot | cdc
    from_lsn            BINARY(10)    NULL,
    to_lsn              BINARY(10)    NOT NULL,
    started_at          DATETIME2(0)  NOT NULL CONSTRAINT df_load_started DEFAULT SYSUTCDATETIME(),
    finished_at         DATETIME2(0)  NULL,
    status              VARCHAR(10)   NOT NULL CONSTRAINT df_load_status DEFAULT 'running',
    rows_staged         INT           NULL,
    customer_versions   INT           NULL,       -- new dim_customer rows (new customers + SCD2 versions)
    product_versions    INT           NULL,
    orders_upserted     INT           NULL,
    lines_upserted      INT           NULL,
    lines_deleted       INT           NULL,
    error_message       NVARCHAR(4000) NULL
);

IF OBJECT_ID('etl.reconciliation') IS NULL
CREATE TABLE etl.reconciliation (
    load_id       INT           NOT NULL,
    check_name    VARCHAR(50)   NOT NULL,
    source_value  DECIMAL(18,2) NULL,
    target_value  DECIMAL(18,2) NULL,
    passed        BIT           NOT NULL,
    checked_at    DATETIME2(0)  NOT NULL CONSTRAINT df_recon_checked DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_reconciliation PRIMARY KEY (load_id, check_name)
);
GO

------------------------------------------------------------------------------
-- Staging: one table per source table, truncated and refilled every run.
-- cdc_op is I (insert), U (update) or D (delete). Columns other than the key are
-- nullable on purpose: staging takes whatever arrives and the procedures decide.
------------------------------------------------------------------------------
IF OBJECT_ID('stg.customers') IS NULL
CREATE TABLE stg.customers (
    cdc_op       CHAR(1)       NOT NULL,
    customer_id  INT           NOT NULL,
    first_name   NVARCHAR(50)  NULL,
    last_name    NVARCHAR(50)  NULL,
    email        NVARCHAR(120) NULL,
    city         NVARCHAR(80)  NULL,
    state        CHAR(2)       NULL,
    created_at   DATETIME2(0)  NULL,
    updated_at   DATETIME2(0)  NULL
);

IF OBJECT_ID('stg.products') IS NULL
CREATE TABLE stg.products (
    cdc_op          CHAR(1)       NOT NULL,
    product_id      INT           NOT NULL,
    sku             VARCHAR(20)   NULL,
    product_name    NVARCHAR(100) NULL,
    category        NVARCHAR(40)  NULL,
    material        VARCHAR(10)   NULL,
    list_price      DECIMAL(8,2)  NULL,
    filament_grams  DECIMAL(7,1)  NULL,
    print_minutes   INT           NULL,
    is_active       BIT           NULL,
    created_at      DATETIME2(0)  NULL,
    updated_at      DATETIME2(0)  NULL
);

IF OBJECT_ID('stg.orders') IS NULL
CREATE TABLE stg.orders (
    cdc_op            CHAR(1)      NOT NULL,
    order_id          INT          NOT NULL,
    customer_id       INT          NULL,
    channel           VARCHAR(20)  NULL,
    status            VARCHAR(12)  NULL,
    shipping_fee      DECIMAL(6,2) NULL,
    ordered_at        DATETIME2(0) NULL,
    print_started_at  DATETIME2(0) NULL,
    shipped_at        DATETIME2(0) NULL,
    delivered_at      DATETIME2(0) NULL,
    cancelled_at      DATETIME2(0) NULL,
    updated_at        DATETIME2(0) NULL
);

IF OBJECT_ID('stg.order_items') IS NULL
CREATE TABLE stg.order_items (
    cdc_op         CHAR(1)      NOT NULL,
    order_item_id  INT          NOT NULL,
    order_id       INT          NULL,
    product_id     INT          NULL,
    quantity       SMALLINT     NULL,
    unit_price     DECIMAL(8,2) NULL,
    updated_at     DATETIME2(0) NULL
);
GO

------------------------------------------------------------------------------
-- Star schema
------------------------------------------------------------------------------
IF OBJECT_ID('dw.dim_date') IS NULL
CREATE TABLE dw.dim_date (
    date_key     INT          NOT NULL CONSTRAINT pk_dim_date PRIMARY KEY,   -- yyyymmdd
    full_date    DATE         NOT NULL,
    year         SMALLINT     NOT NULL,
    quarter      TINYINT      NOT NULL,
    month        TINYINT      NOT NULL,
    month_name   VARCHAR(10)  NOT NULL,
    day_of_week  TINYINT      NOT NULL,   -- 1 = Monday
    day_name     VARCHAR(10)  NOT NULL,
    is_weekend   BIT          NOT NULL
);
GO

IF NOT EXISTS (SELECT 1 FROM dw.dim_date)
BEGIN
    WITH n AS (
        SELECT TOP (DATEDIFF(DAY, '2024-01-01', '2030-12-31') + 1)
               ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS i
        FROM sys.all_objects a CROSS JOIN sys.all_objects b
    ), d AS (
        SELECT DATEADD(DAY, i, CAST('2024-01-01' AS DATE)) AS full_date FROM n
    )
    INSERT dw.dim_date
    SELECT CONVERT(INT, CONVERT(CHAR(8), full_date, 112)),
           full_date,
           YEAR(full_date),
           DATEPART(QUARTER, full_date),
           MONTH(full_date),
           DATENAME(MONTH, full_date),
           (DATEPART(WEEKDAY, full_date) + @@DATEFIRST - 2) % 7 + 1,
           DATENAME(WEEKDAY, full_date),
           CASE WHEN (DATEPART(WEEKDAY, full_date) + @@DATEFIRST - 2) % 7 + 1 >= 6 THEN 1 ELSE 0 END
    FROM d;
END
GO

-- Customers: city/state are tracked as SCD Type 2 (where a customer lived when they ordered),
-- name and email are Type 1 (fixed in place on every version).
IF OBJECT_ID('dw.dim_customer') IS NULL
CREATE TABLE dw.dim_customer (
    customer_key  INT IDENTITY(1,1) CONSTRAINT pk_dim_customer PRIMARY KEY,
    customer_id   INT           NOT NULL,
    full_name     NVARCHAR(101) NOT NULL,
    email         NVARCHAR(120) NOT NULL,
    city          NVARCHAR(80)  NOT NULL,
    state         CHAR(2)       NOT NULL,
    valid_from    DATETIME2(0)  NOT NULL,
    valid_to      DATETIME2(0)  NOT NULL CONSTRAINT df_dim_customer_to DEFAULT '9999-12-31',
    is_current    BIT           NOT NULL,
    is_deleted    BIT           NOT NULL CONSTRAINT df_dim_customer_del DEFAULT 0
);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ux_dim_customer_current')
    CREATE UNIQUE INDEX ux_dim_customer_current ON dw.dim_customer (customer_id) WHERE is_current = 1;
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_dim_customer_id')
    CREATE INDEX ix_dim_customer_id ON dw.dim_customer (customer_id, valid_from) INCLUDE (valid_to);
GO

-- Products: category, material and list price are Type 2; the rest is Type 1.
IF OBJECT_ID('dw.dim_product') IS NULL
CREATE TABLE dw.dim_product (
    product_key     INT IDENTITY(1,1) CONSTRAINT pk_dim_product PRIMARY KEY,
    product_id      INT           NOT NULL,
    sku             VARCHAR(20)   NOT NULL,
    product_name    NVARCHAR(100) NOT NULL,
    category        NVARCHAR(40)  NOT NULL,
    material        VARCHAR(10)   NOT NULL,
    list_price      DECIMAL(8,2)  NOT NULL,
    filament_grams  DECIMAL(7,1)  NOT NULL,
    print_minutes   INT           NOT NULL,
    is_active       BIT           NOT NULL,
    valid_from      DATETIME2(0)  NOT NULL,
    valid_to        DATETIME2(0)  NOT NULL CONSTRAINT df_dim_product_to DEFAULT '9999-12-31',
    is_current      BIT           NOT NULL,
    is_deleted      BIT           NOT NULL CONSTRAINT df_dim_product_del DEFAULT 0
);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ux_dim_product_current')
    CREATE UNIQUE INDEX ux_dim_product_current ON dw.dim_product (product_id) WHERE is_current = 1;
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_dim_product_id')
    CREATE INDEX ix_dim_product_id ON dw.dim_product (product_id, valid_from) INCLUDE (valid_to);
GO

-- One row per order, updated as it moves through its milestones (accumulating snapshot).
IF OBJECT_ID('dw.fact_order') IS NULL
CREATE TABLE dw.fact_order (
    order_id              INT          NOT NULL CONSTRAINT pk_fact_order PRIMARY KEY,
    customer_key          INT          NOT NULL CONSTRAINT fk_fact_order_customer REFERENCES dw.dim_customer (customer_key),
    ordered_at            DATETIME2(0) NOT NULL,
    order_date_key        INT          NOT NULL CONSTRAINT fk_fact_order_date REFERENCES dw.dim_date (date_key),
    print_start_date_key  INT          NULL,
    shipped_date_key      INT          NULL,
    delivered_date_key    INT          NULL,
    cancelled_date_key    INT          NULL,
    channel               VARCHAR(20)  NOT NULL,
    status                VARCHAR(12)  NOT NULL,
    units                 INT          NOT NULL CONSTRAINT df_fact_order_units DEFAULT 0,
    order_revenue         DECIMAL(10,2) NOT NULL CONSTRAINT df_fact_order_rev DEFAULT 0,
    shipping_fee          DECIMAL(6,2) NOT NULL,
    days_to_ship          INT          NULL,
    days_to_deliver       INT          NULL,
    updated_at            DATETIME2(0) NOT NULL
);
GO

-- One row per order line (transaction grain). Product and customer keys point at the
-- dimension version that was current when the order was placed.
IF OBJECT_ID('dw.fact_order_line') IS NULL
CREATE TABLE dw.fact_order_line (
    order_item_id   INT           NOT NULL CONSTRAINT pk_fact_order_line PRIMARY KEY,
    order_id        INT           NOT NULL,
    order_date_key  INT           NOT NULL CONSTRAINT fk_fact_line_date REFERENCES dw.dim_date (date_key),
    customer_key    INT           NOT NULL CONSTRAINT fk_fact_line_customer REFERENCES dw.dim_customer (customer_key),
    product_key     INT           NOT NULL CONSTRAINT fk_fact_line_product REFERENCES dw.dim_product (product_key),
    channel         VARCHAR(20)   NOT NULL,
    quantity        SMALLINT      NOT NULL,
    unit_price      DECIMAL(8,2)  NOT NULL,
    list_price      DECIMAL(8,2)  NOT NULL,   -- list price of the product version at order time
    line_revenue    DECIMAL(10,2) NOT NULL,
    filament_grams  DECIMAL(9,1)  NOT NULL,
    updated_at      DATETIME2(0)  NOT NULL
);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_fact_line_order')
    CREATE INDEX ix_fact_line_order ON dw.fact_order_line (order_id);
GO
