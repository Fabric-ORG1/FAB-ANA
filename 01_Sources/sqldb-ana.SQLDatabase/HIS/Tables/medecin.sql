CREATE TABLE [HIS].[medecin] (
    [medecin_id] BIGINT         IDENTITY (1, 1) NOT NULL,
    [service_id] BIGINT         NULL,
    [matricule]  VARCHAR (60)   NOT NULL,
    [prenom]     NVARCHAR (120) NOT NULL,
    [nom]        NVARCHAR (120) NOT NULL,
    [specialite] NVARCHAR (150) NULL,
    [telephone]  VARCHAR (30)   NULL,
    [email]      VARCHAR (200)  NULL,
    [created_at] DATETIME2 (7)  CONSTRAINT [DF_medecin_created] DEFAULT (sysutcdatetime()) NOT NULL,
    [updated_at] DATETIME2 (7)  CONSTRAINT [DF_medecin_updated] DEFAULT (sysutcdatetime()) NOT NULL,
    [deleted_at] DATETIME2 (7)  NULL,
    CONSTRAINT [PK_medecin] PRIMARY KEY CLUSTERED ([medecin_id] ASC),
    CONSTRAINT [FK_medecin_service] FOREIGN KEY ([service_id]) REFERENCES [HIS].[service] ([service_id]),
    CONSTRAINT [UQ_medecin_matricule] UNIQUE NONCLUSTERED ([matricule] ASC)
);


GO


CREATE   TRIGGER HIS.trg_medecin_soft_delete
ON HIS.medecin
INSTEAD OF DELETE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE m
    SET deleted_at = SYSUTCDATETIME(),
        updated_at = SYSUTCDATETIME()
    FROM HIS.medecin m
    INNER JOIN deleted d ON d.medecin_id = m.medecin_id
    WHERE m.deleted_at IS NULL;
END;

GO


CREATE   TRIGGER HIS.trg_medecin_updated_at
ON HIS.medecin
AFTER UPDATE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE m
    SET updated_at = SYSUTCDATETIME()
    FROM HIS.medecin m
    INNER JOIN inserted i ON i.medecin_id = m.medecin_id;
END;

GO

