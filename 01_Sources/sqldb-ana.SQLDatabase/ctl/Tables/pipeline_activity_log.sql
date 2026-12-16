CREATE TABLE [ctl].[pipeline_activity_log] (
    [log_id]          BIGINT          IDENTITY (1, 1) NOT NULL,
    [pipeline_name]   VARCHAR (100)   NOT NULL,
    [pipeline_run_id] VARCHAR (200)   NULL,
    [source_schema]   VARCHAR (50)    NULL,
    [source_table]    VARCHAR (100)   NULL,
    [activity_name]   VARCHAR (200)   NOT NULL,
    [activity_status] VARCHAR (50)    NOT NULL,
    [start_time]      DATETIME2 (7)   NULL,
    [end_time]        DATETIME2 (7)   NULL,
    [old_watermark]   DATETIME2 (7)   NULL,
    [new_watermark]   DATETIME2 (7)   NULL,
    [rows_copied]     BIGINT          NULL,
    [error_message]   NVARCHAR (4000) NULL,
    [logged_at]       DATETIME2 (7)   DEFAULT (sysutcdatetime()) NULL,
    PRIMARY KEY CLUSTERED ([log_id] ASC)
);


GO

