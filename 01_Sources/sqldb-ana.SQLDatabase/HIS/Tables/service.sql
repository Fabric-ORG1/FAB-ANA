CREATE TABLE [HIS].[service] (
    [service_id]  BIGINT         IDENTITY (1, 1) NOT NULL,
    [clinique_id] BIGINT         NOT NULL,
    [code]        VARCHAR (50)   NOT NULL,
    [nom]         NVARCHAR (200) NOT NULL,
    [created_at]  DATETIME2 (7)  CONSTRAINT [DF_service_created] DEFAULT (sysutcdatetime()) NOT NULL,
    [updated_at]  DATETIME2 (7)  CONSTRAINT [DF_service_updated] DEFAULT (sysutcdatetime()) NOT NULL,
    [deleted_at]  DATETIME2 (7)  NULL,
    CONSTRAINT [PK_service] PRIMARY KEY CLUSTERED ([service_id] ASC),
    CONSTRAINT [FK_service_clinique] FOREIGN KEY ([clinique_id]) REFERENCES [HIS].[clinique] ([clinique_id]),
    CONSTRAINT [UQ_service_clinique_code] UNIQUE NONCLUSTERED ([clinique_id] ASC, [code] ASC)
);


GO


CREATE   TRIGGER HIS.trg_service_soft_delete
ON HIS.service
INSTEAD OF DELETE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE s
    SET deleted_at = SYSUTCDATETIME(),
        updated_at = SYSUTCDATETIME()
    FROM HIS.service s
    INNER JOIN deleted d ON d.service_id = s.service_id
    WHERE s.deleted_at IS NULL;
END;

GO


CREATE   TRIGGER HIS.trg_service_updated_at
ON HIS.service
AFTER UPDATE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE s
    SET updated_at = SYSUTCDATETIME()
    FROM HIS.service s
    INNER JOIN inserted i ON i.service_id = s.service_id;
END;

GO

