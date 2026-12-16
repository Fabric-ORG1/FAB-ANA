CREATE TABLE [ctl].[pipeline_watermark] (
    [pipeline_name]    VARCHAR (100) NOT NULL,
    [source_schema]    VARCHAR (50)  NOT NULL,
    [source_table]     VARCHAR (100) NOT NULL,
    [watermark_column] VARCHAR (50)  DEFAULT ('updated_at') NOT NULL,
    [last_watermark]   DATETIME2 (7) NOT NULL,
    [last_success_at]  DATETIME2 (7) NULL,
    CONSTRAINT [PK_pipeline_watermark] PRIMARY KEY CLUSTERED ([pipeline_name] ASC, [source_schema] ASC, [source_table] ASC)
);


GO

