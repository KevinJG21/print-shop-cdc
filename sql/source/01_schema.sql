-- Source system: the print shop's order database (OLTP).
-- Runs inside the printshop database. Safe to re-run: tables are only created if missing.

IF OBJECT_ID('dbo.customers') IS NULL
CREATE TABLE dbo.customers (
    customer_id     INT IDENTITY(1,1) CONSTRAINT pk_customers PRIMARY KEY,
    first_name      NVARCHAR(50)  NOT NULL,
    last_name       NVARCHAR(50)  NOT NULL,
    email           NVARCHAR(120) NOT NULL CONSTRAINT uq_customers_email UNIQUE,
    city            NVARCHAR(80)  NOT NULL,
    state           CHAR(2)       NOT NULL,
    created_at      DATETIME2(0)  NOT NULL,
    updated_at      DATETIME2(0)  NOT NULL
);
GO

IF OBJECT_ID('dbo.products') IS NULL
CREATE TABLE dbo.products (
    product_id      INT IDENTITY(1,1) CONSTRAINT pk_products PRIMARY KEY,
    sku             VARCHAR(20)   NOT NULL CONSTRAINT uq_products_sku UNIQUE,
    product_name    NVARCHAR(100) NOT NULL,
    category        NVARCHAR(40)  NOT NULL,
    material        VARCHAR(10)   NOT NULL,
    list_price      DECIMAL(8,2)  NOT NULL,
    filament_grams  DECIMAL(7,1)  NOT NULL,   -- filament (or resin) used per unit
    print_minutes   INT           NOT NULL,
    is_active       BIT           NOT NULL CONSTRAINT df_products_active DEFAULT 1,
    created_at      DATETIME2(0)  NOT NULL,
    updated_at      DATETIME2(0)  NOT NULL
);
GO

IF OBJECT_ID('dbo.orders') IS NULL
CREATE TABLE dbo.orders (
    order_id          INT IDENTITY(1,1) CONSTRAINT pk_orders PRIMARY KEY,
    customer_id       INT          NOT NULL CONSTRAINT fk_orders_customer REFERENCES dbo.customers (customer_id),
    channel           VARCHAR(20)  NOT NULL,
    status            VARCHAR(12)  NOT NULL CONSTRAINT ck_orders_status
                          CHECK (status IN ('placed', 'printing', 'shipped', 'delivered', 'cancelled')),
    shipping_fee      DECIMAL(6,2) NOT NULL,
    ordered_at        DATETIME2(0) NOT NULL,
    print_started_at  DATETIME2(0) NULL,
    shipped_at        DATETIME2(0) NULL,
    delivered_at      DATETIME2(0) NULL,
    cancelled_at      DATETIME2(0) NULL,
    updated_at        DATETIME2(0) NOT NULL
);
GO

IF OBJECT_ID('dbo.order_items') IS NULL
CREATE TABLE dbo.order_items (
    order_item_id   INT IDENTITY(1,1) CONSTRAINT pk_order_items PRIMARY KEY,
    order_id        INT          NOT NULL CONSTRAINT fk_items_order REFERENCES dbo.orders (order_id),
    product_id      INT          NOT NULL CONSTRAINT fk_items_product REFERENCES dbo.products (product_id),
    quantity        SMALLINT     NOT NULL CONSTRAINT ck_items_qty CHECK (quantity > 0),
    unit_price      DECIMAL(8,2) NOT NULL,   -- price actually charged, can differ from list_price
    updated_at      DATETIME2(0) NOT NULL
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_order_items_order')
    CREATE INDEX ix_order_items_order ON dbo.order_items (order_id);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_orders_status')
    CREATE INDEX ix_orders_status ON dbo.orders (status) INCLUDE (ordered_at, print_started_at, shipped_at);
GO

-- One-row table the pipeline touches before each run. Once that write shows up in the CDC
-- change table, everything committed before it has been captured too (the log is read in order).
IF OBJECT_ID('dbo.cdc_heartbeat') IS NULL
BEGIN
    CREATE TABLE dbo.cdc_heartbeat (
        id       TINYINT      NOT NULL CONSTRAINT pk_cdc_heartbeat PRIMARY KEY,
        beat     BIGINT       NOT NULL,
        beat_at  DATETIME2(0) NOT NULL
    );
    INSERT dbo.cdc_heartbeat (id, beat, beat_at) VALUES (1, 0, SYSUTCDATETIME());
END
GO

-- The simulator's calendar lives in its own schema so it is clearly not part of the shop.
IF SCHEMA_ID('sim') IS NULL EXEC ('CREATE SCHEMA sim');
GO
IF OBJECT_ID('sim.clock') IS NULL
    CREATE TABLE sim.clock (id TINYINT NOT NULL PRIMARY KEY, last_day DATE NOT NULL);
GO
