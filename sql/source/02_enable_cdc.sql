-- Turn on change data capture for the database and each shop table.
-- Needs sysadmin, and SQL Server Agent must be running for the capture job to read the log.

IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()) = 0
    EXEC sys.sp_cdc_enable_db;
GO

DECLARE @table SYSNAME;
DECLARE tables_to_track CURSOR LOCAL FAST_FORWARD FOR
    SELECT t.name
    FROM (VALUES ('customers'), ('products'), ('orders'), ('order_items'), ('cdc_heartbeat')) AS t (name)
    WHERE NOT EXISTS (
        SELECT 1 FROM cdc.change_tables ct
        WHERE ct.source_object_id = OBJECT_ID(N'dbo.' + t.name)
    );

OPEN tables_to_track;
FETCH NEXT FROM tables_to_track INTO @table;
WHILE @@FETCH_STATUS = 0
BEGIN
    -- @supports_net_changes = 1 generates cdc.fn_cdc_get_net_changes_dbo_<table>,
    -- which collapses many changes to a row into its final state for a given LSN range.
    EXEC sys.sp_cdc_enable_table
        @source_schema        = N'dbo',
        @source_name          = @table,
        @role_name            = NULL,
        @supports_net_changes = 1;
    FETCH NEXT FROM tables_to_track INTO @table;
END
CLOSE tables_to_track;
DEALLOCATE tables_to_track;
GO
