CREATE OR ALTER PROCEDURE ctl.usp_log_pipeline_activity
    @pipeline_name VARCHAR(100),
    @pipeline_run_id VARCHAR(200),
    @source_schema VARCHAR(50),
    @source_table VARCHAR(100),
    @activity_name VARCHAR(200),
    @activity_status VARCHAR(50),
    @start_time DATETIME2(7),
    @end_time DATETIME2(7),
    @old_watermark DATETIME2(7) = NULL,
    @new_watermark DATETIME2(7) = NULL,
    @rows_copied BIGINT = NULL,
    @error_message NVARCHAR(4000) = NULL
AS
BEGIN
    SET NOCOUNT ON;

    INSERT INTO ctl.pipeline_activity_log
    (
        pipeline_name,
        pipeline_run_id,
        source_schema,
        source_table,
        activity_name,
        activity_status,
        start_time,
        end_time,
        old_watermark,
        new_watermark,
        rows_copied,
        error_message
    )
    VALUES
    (
        @pipeline_name,
        @pipeline_run_id,
        @source_schema,
        @source_table,
        @activity_name,
        @activity_status,
        @start_time,
        @end_time,
        @old_watermark,
        @new_watermark,
        @rows_copied,
        @error_message
    );
END;
GO