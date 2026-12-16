CREATE TABLE [HIS].[famille_acte] (
    [famille_acte_id] BIGINT         IDENTITY (1, 1) NOT NULL,
    [code]            VARCHAR (50)   NOT NULL,
    [libelle]         NVARCHAR (200) NOT NULL,
    [created_at]      DATETIME2 (7)  CONSTRAINT [DF_famacte_created] DEFAULT (sysutcdatetime()) NOT NULL,
    [updated_at]      DATETIME2 (7)  CONSTRAINT [DF_famacte_updated] DEFAULT (sysutcdatetime()) NOT NULL,
    [deleted_at]      DATETIME2 (7)  NULL,
    CONSTRAINT [PK_famille_acte] PRIMARY KEY CLUSTERED ([famille_acte_id] ASC),
    CONSTRAINT [UQ_famille_acte_code] UNIQUE NONCLUSTERED ([code] ASC)
);


GO


CREATE   TRIGGER HIS.trg_famille_acte_soft_delete
ON HIS.famille_acte
INSTEAD OF DELETE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE f
    SET deleted_at = SYSUTCDATETIME(),
        updated_at = SYSUTCDATETIME()
    FROM HIS.famille_acte f
    INNER JOIN deleted d ON d.famille_acte_id = f.famille_acte_id
    WHERE f.deleted_at IS NULL;
END;

GO


CREATE   TRIGGER HIS.trg_famille_acte_updated_at
ON HIS.famille_acte
AFTER UPDATE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE f
    SET updated_at = SYSUTCDATETIME()
    FROM HIS.famille_acte f
    INNER JOIN inserted i ON i.famille_acte_id = f.famille_acte_id;
END;

GO

