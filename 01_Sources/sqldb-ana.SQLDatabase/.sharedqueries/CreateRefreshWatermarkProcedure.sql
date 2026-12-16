CREATE OR ALTER PROCEDURE ctl.usp_refresh_pipeline_watermark
    @pipeline_name    VARCHAR(100),
    @source_schema    VARCHAR(50),
    @source_table     VARCHAR(100),
    @watermark_column VARCHAR(50)
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @sql NVARCHAR(MAX);
    DECLARE @max_watermark DATETIME2(7);

    SET @sql = N'
        SELECT @out = MAX(' + QUOTENAME(@watermark_column) + N')
        FROM ' + QUOTENAME(@source_schema) + N'.' + QUOTENAME(@source_table) + N';';

    EXEC sp_executesql
        @sql,
        N'@out DATETIME2(7) OUTPUT',
        @out = @max_watermark OUTPUT;

    IF @max_watermark IS NULL
        RETURN;

    UPDATE ctl.pipeline_watermark
    SET
        last_watermark  = @max_watermark,
        last_success_at = SYSUTCDATETIME()
    WHERE pipeline_name = @pipeline_name
      AND source_schema = @source_schema
      AND source_table  = @source_table;

    IF @@ROWCOUNT = 0
    BEGIN
        THROW 50001, 'Aucune ligne watermark mise à jour.', 1;
    END
END;
GO