-- Load procedures. Python fills stg.* with one run's changes, then calls etl.usp_run_load,
-- which applies everything and moves the watermark in a single transaction.

CREATE OR ALTER FUNCTION etl.fn_date_key (@d DATETIME2(0))
RETURNS INT
AS
BEGIN
    RETURN CONVERT(INT, CONVERT(CHAR(8), @d, 112));
END
GO

------------------------------------------------------------------------------
-- Snapshot mode only: staging holds every live source row, so anything the warehouse
-- still has that is missing from the snapshot was deleted while CDC wasn't watching.
------------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE etl.usp_add_snapshot_deletes
AS
BEGIN
    SET NOCOUNT ON;

    INSERT stg.customers (cdc_op, customer_id)
    SELECT 'D', d.customer_id
    FROM dw.dim_customer d
    WHERE d.is_current = 1 AND d.is_deleted = 0
      AND NOT EXISTS (SELECT 1 FROM stg.customers s WHERE s.customer_id = d.customer_id);

    INSERT stg.products (cdc_op, product_id)
    SELECT 'D', d.product_id
    FROM dw.dim_product d
    WHERE d.is_current = 1 AND d.is_deleted = 0
      AND NOT EXISTS (SELECT 1 FROM stg.products s WHERE s.product_id = d.product_id);

    INSERT stg.orders (cdc_op, order_id)
    SELECT 'D', f.order_id
    FROM dw.fact_order f
    WHERE NOT EXISTS (SELECT 1 FROM stg.orders s WHERE s.order_id = f.order_id);

    INSERT stg.order_items (cdc_op, order_item_id)
    SELECT 'D', f.order_item_id
    FROM dw.fact_order_line f
    WHERE NOT EXISTS (SELECT 1 FROM stg.order_items s WHERE s.order_item_id = f.order_item_id);
END
GO

------------------------------------------------------------------------------
-- dim_customer: SCD Type 2 on city/state, Type 1 on name/email, soft deletes.
------------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE etl.usp_load_dim_customer
    @versions INT OUTPUT
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @actions TABLE (merge_action NVARCHAR(10), customer_id INT);

    -- Type 1: a corrected name or email is fixed on every version of the customer
    UPDATE d
    SET full_name = CONCAT(s.first_name, N' ', s.last_name),
        email     = s.email
    FROM dw.dim_customer d
    JOIN stg.customers s ON s.customer_id = d.customer_id
    WHERE s.cdc_op IN ('I', 'U')
      AND (d.full_name <> CONCAT(s.first_name, N' ', s.last_name) OR d.email <> s.email);

    -- Type 2, step 1: insert new customers, and close the current row of anyone who moved
    MERGE dw.dim_customer AS t
    USING (SELECT * FROM stg.customers WHERE cdc_op IN ('I', 'U')) AS s
        ON t.customer_id = s.customer_id AND t.is_current = 1
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (customer_id, full_name, email, city, state, valid_from, is_current)
        VALUES (s.customer_id, CONCAT(s.first_name, N' ', s.last_name), s.email, s.city, s.state, s.created_at, 1)
    WHEN MATCHED AND (t.city <> s.city OR t.state <> s.state) THEN
        UPDATE SET t.valid_to = s.updated_at, t.is_current = 0
    OUTPUT $action, s.customer_id INTO @actions (merge_action, customer_id);

    -- Type 2, step 2: open a new current row for each customer closed above.
    -- (Two statements, because INSERT ... SELECT FROM (MERGE ... OUTPUT) isn't allowed on a
    -- table that foreign keys point at.)
    INSERT dw.dim_customer (customer_id, full_name, email, city, state, valid_from, is_current)
    SELECT s.customer_id, CONCAT(s.first_name, N' ', s.last_name), s.email, s.city, s.state, s.updated_at, 1
    FROM stg.customers s
    JOIN @actions a ON a.customer_id = s.customer_id AND a.merge_action = 'UPDATE'
    WHERE s.cdc_op IN ('I', 'U');

    SET @versions = @@ROWCOUNT;
    SET @versions += (SELECT COUNT(*) FROM @actions WHERE merge_action = 'INSERT');

    -- Deletes: keep the row so old facts still join, but flag it
    UPDATE d
    SET is_deleted = 1
    FROM dw.dim_customer d
    JOIN stg.customers s ON s.customer_id = d.customer_id AND s.cdc_op = 'D'
    WHERE d.is_current = 1 AND d.is_deleted = 0;
END
GO

------------------------------------------------------------------------------
-- dim_product: SCD Type 2 on category, material and list price; Type 1 on the rest.
------------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE etl.usp_load_dim_product
    @versions INT OUTPUT
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @actions TABLE (merge_action NVARCHAR(10), product_id INT);

    UPDATE d
    SET sku            = s.sku,
        product_name   = s.product_name,
        filament_grams = s.filament_grams,
        print_minutes  = s.print_minutes,
        is_active      = s.is_active
    FROM dw.dim_product d
    JOIN stg.products s ON s.product_id = d.product_id
    WHERE s.cdc_op IN ('I', 'U')
      AND (d.sku <> s.sku OR d.product_name <> s.product_name OR d.filament_grams <> s.filament_grams
           OR d.print_minutes <> s.print_minutes OR d.is_active <> s.is_active);

    MERGE dw.dim_product AS t
    USING (SELECT * FROM stg.products WHERE cdc_op IN ('I', 'U')) AS s
        ON t.product_id = s.product_id AND t.is_current = 1
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (product_id, sku, product_name, category, material, list_price, filament_grams,
                print_minutes, is_active, valid_from, is_current)
        VALUES (s.product_id, s.sku, s.product_name, s.category, s.material, s.list_price, s.filament_grams,
                s.print_minutes, s.is_active, s.created_at, 1)
    WHEN MATCHED AND (t.category <> s.category OR t.material <> s.material OR t.list_price <> s.list_price) THEN
        UPDATE SET t.valid_to = s.updated_at, t.is_current = 0
    OUTPUT $action, s.product_id INTO @actions (merge_action, product_id);

    INSERT dw.dim_product (product_id, sku, product_name, category, material, list_price, filament_grams,
                           print_minutes, is_active, valid_from, is_current)
    SELECT s.product_id, s.sku, s.product_name, s.category, s.material, s.list_price, s.filament_grams,
           s.print_minutes, s.is_active, s.updated_at, 1
    FROM stg.products s
    JOIN @actions a ON a.product_id = s.product_id AND a.merge_action = 'UPDATE'
    WHERE s.cdc_op IN ('I', 'U');

    SET @versions = @@ROWCOUNT;
    SET @versions += (SELECT COUNT(*) FROM @actions WHERE merge_action = 'INSERT');

    UPDATE d
    SET is_deleted = 1
    FROM dw.dim_product d
    JOIN stg.products s ON s.product_id = d.product_id AND s.cdc_op = 'D'
    WHERE d.is_current = 1 AND d.is_deleted = 0;
END
GO

------------------------------------------------------------------------------
-- fact_order: one row per order, milestones filled in as the order moves along.
------------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE etl.usp_load_fact_order
    @upserted INT OUTPUT
AS
BEGIN
    SET NOCOUNT ON;

    -- The shop cancels orders instead of deleting them, but a hard delete is still handled.
    DELETE f FROM dw.fact_order_line f JOIN stg.orders s ON s.order_id = f.order_id WHERE s.cdc_op = 'D';
    DELETE f FROM dw.fact_order f      JOIN stg.orders s ON s.order_id = f.order_id WHERE s.cdc_op = 'D';

    MERGE dw.fact_order AS t
    USING (
        SELECT o.order_id,
               c.customer_key,
               o.ordered_at,
               etl.fn_date_key(o.ordered_at)       AS order_date_key,
               etl.fn_date_key(o.print_started_at) AS print_start_date_key,
               etl.fn_date_key(o.shipped_at)       AS shipped_date_key,
               etl.fn_date_key(o.delivered_at)     AS delivered_date_key,
               etl.fn_date_key(o.cancelled_at)     AS cancelled_date_key,
               o.channel,
               o.status,
               o.shipping_fee,
               DATEDIFF(DAY, o.ordered_at, o.shipped_at)   AS days_to_ship,
               DATEDIFF(DAY, o.ordered_at, o.delivered_at) AS days_to_deliver,
               o.updated_at
        FROM stg.orders o
        -- the customer version that was current when the order was placed
        CROSS APPLY (
            SELECT TOP (1) d.customer_key
            FROM dw.dim_customer d
            WHERE d.customer_id = o.customer_id
            ORDER BY CASE WHEN o.ordered_at >= d.valid_from AND o.ordered_at < d.valid_to THEN 0 ELSE 1 END,
                     d.valid_from DESC
        ) c
        WHERE o.cdc_op IN ('I', 'U')
    ) AS s
        ON t.order_id = s.order_id
    WHEN MATCHED THEN UPDATE SET
        t.customer_key         = s.customer_key,
        t.print_start_date_key = s.print_start_date_key,
        t.shipped_date_key     = s.shipped_date_key,
        t.delivered_date_key   = s.delivered_date_key,
        t.cancelled_date_key   = s.cancelled_date_key,
        t.status               = s.status,
        t.shipping_fee         = s.shipping_fee,
        t.days_to_ship         = s.days_to_ship,
        t.days_to_deliver      = s.days_to_deliver,
        t.updated_at           = s.updated_at
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (order_id, customer_key, ordered_at, order_date_key, print_start_date_key, shipped_date_key,
                delivered_date_key, cancelled_date_key, channel, status, shipping_fee, days_to_ship,
                days_to_deliver, updated_at)
        VALUES (s.order_id, s.customer_key, s.ordered_at, s.order_date_key, s.print_start_date_key,
                s.shipped_date_key, s.delivered_date_key, s.cancelled_date_key, s.channel, s.status,
                s.shipping_fee, s.days_to_ship, s.days_to_deliver, s.updated_at);

    SET @upserted = @@ROWCOUNT;
END
GO

------------------------------------------------------------------------------
-- fact_order_line: inserts, updates and deletes, then refresh the order totals.
-- Runs after usp_load_fact_order so every line can find its order.
------------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE etl.usp_load_fact_order_line
    @upserted INT OUTPUT,
    @deleted  INT OUTPUT
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @touched TABLE (order_id INT);

    DELETE f
    OUTPUT deleted.order_id INTO @touched (order_id)
    FROM dw.fact_order_line f
    JOIN stg.order_items s ON s.order_item_id = f.order_item_id
    WHERE s.cdc_op = 'D';

    SET @deleted = @@ROWCOUNT;

    MERGE dw.fact_order_line AS t
    USING (
        SELECT i.order_item_id,
               i.order_id,
               o.order_date_key,
               o.customer_key,
               p.product_key,
               o.channel,
               i.quantity,
               i.unit_price,
               p.list_price,
               CAST(i.quantity * i.unit_price AS DECIMAL(10,2))    AS line_revenue,
               CAST(i.quantity * p.filament_grams AS DECIMAL(9,1)) AS filament_grams,
               i.updated_at
        FROM stg.order_items i
        JOIN dw.fact_order o ON o.order_id = i.order_id
        -- the product version (and so the list price) in effect when the order was placed
        CROSS APPLY (
            SELECT TOP (1) d.product_key, d.list_price, d.filament_grams
            FROM dw.dim_product d
            WHERE d.product_id = i.product_id
            ORDER BY CASE WHEN o.ordered_at >= d.valid_from AND o.ordered_at < d.valid_to THEN 0 ELSE 1 END,
                     d.valid_from DESC
        ) p
        WHERE i.cdc_op IN ('I', 'U')
    ) AS s
        ON t.order_item_id = s.order_item_id
    WHEN MATCHED THEN UPDATE SET
        t.product_key    = s.product_key,
        t.quantity       = s.quantity,
        t.unit_price     = s.unit_price,
        t.list_price     = s.list_price,
        t.line_revenue   = s.line_revenue,
        t.filament_grams = s.filament_grams,
        t.updated_at     = s.updated_at
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (order_item_id, order_id, order_date_key, customer_key, product_key, channel, quantity,
                unit_price, list_price, line_revenue, filament_grams, updated_at)
        VALUES (s.order_item_id, s.order_id, s.order_date_key, s.customer_key, s.product_key, s.channel,
                s.quantity, s.unit_price, s.list_price, s.line_revenue, s.filament_grams, s.updated_at)
    OUTPUT inserted.order_id INTO @touched (order_id);

    SET @upserted = @@ROWCOUNT;

    -- Order totals for every order that gained, changed or lost a line, plus new orders
    INSERT @touched (order_id) SELECT order_id FROM stg.orders WHERE cdc_op IN ('I', 'U');

    UPDATE f
    SET units         = ISNULL(x.units, 0),
        order_revenue = ISNULL(x.revenue, 0)
    FROM dw.fact_order f
    JOIN (SELECT DISTINCT order_id FROM @touched) t ON t.order_id = f.order_id
    OUTER APPLY (
        SELECT SUM(l.quantity) AS units, SUM(l.line_revenue) AS revenue
        FROM dw.fact_order_line l
        WHERE l.order_id = f.order_id
    ) x;
END
GO

------------------------------------------------------------------------------
-- One run: everything in one transaction, including the watermark.
------------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE etl.usp_run_load
    @load_id     INT,
    @source_name SYSNAME = N'printshop'
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @mode VARCHAR(10), @to_lsn BINARY(10), @status VARCHAR(10);
    SELECT @mode = mode, @to_lsn = to_lsn, @status = status
    FROM etl.load_log
    WHERE load_id = @load_id;

    IF @status IS NULL
        THROW 50001, 'Unknown load_id.', 1;
    IF @status = 'succeeded'
        RETURN;   -- an Airflow retry after a commit that did go through
    IF @status <> 'running'
        THROW 50002, 'This load was abandoned or failed; start a new one.', 1;

    DECLARE @staged INT =
          (SELECT COUNT(*) FROM stg.customers) + (SELECT COUNT(*) FROM stg.products)
        + (SELECT COUNT(*) FROM stg.orders)    + (SELECT COUNT(*) FROM stg.order_items);
    DECLARE @customer_versions INT, @product_versions INT, @orders INT, @lines INT, @lines_deleted INT;

    BEGIN TRY
        BEGIN TRANSACTION;

        IF @mode = 'snapshot'
            EXEC etl.usp_add_snapshot_deletes;

        -- dimensions first, so the facts can look up the right versions
        EXEC etl.usp_load_dim_customer     @versions = @customer_versions OUTPUT;
        EXEC etl.usp_load_dim_product      @versions = @product_versions OUTPUT;
        EXEC etl.usp_load_fact_order       @upserted = @orders OUTPUT;
        EXEC etl.usp_load_fact_order_line  @upserted = @lines OUTPUT, @deleted = @lines_deleted OUTPUT;

        -- The watermark moves in the same transaction as the data: if anything above fails,
        -- neither changes and the next run retries the same LSN range.
        MERGE etl.watermark AS t
        USING (SELECT @source_name AS source_name, @to_lsn AS last_lsn) AS s
            ON t.source_name = s.source_name
        WHEN MATCHED THEN UPDATE SET last_lsn = s.last_lsn, updated_at = SYSUTCDATETIME()
        WHEN NOT MATCHED THEN INSERT (source_name, last_lsn) VALUES (s.source_name, s.last_lsn);

        UPDATE etl.load_log
        SET status            = 'succeeded',
            finished_at       = SYSUTCDATETIME(),
            rows_staged       = @staged,
            customer_versions = @customer_versions,
            product_versions  = @product_versions,
            orders_upserted   = @orders,
            lines_upserted    = @lines,
            lines_deleted     = @lines_deleted
        WHERE load_id = @load_id;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;

        UPDATE etl.load_log
        SET status = 'failed', finished_at = SYSUTCDATETIME(), error_message = ERROR_MESSAGE()
        WHERE load_id = @load_id;

        THROW;
    END CATCH
END
GO
