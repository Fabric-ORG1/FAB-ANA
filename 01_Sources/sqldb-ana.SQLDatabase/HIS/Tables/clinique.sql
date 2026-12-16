CREATE TABLE [HIS].[clinique] (
    [clinique_id] BIGINT         IDENTITY (1, 1) NOT NULL,
    [code]        VARCHAR (50)   NOT NULL,
    [nom]         NVARCHAR (200) NOT NULL,
    [ville]       NVARCHAR (120) NULL,
    [pays]        NVARCHAR (120) NULL,
    [created_at]  DATETIME2 (7)  CONSTRAINT [DF_clinique_created] DEFAULT (sysutcdatetime()) NOT NULL,
    [updated_at]  DATETIME2 (7)  CONSTRAINT [DF_clinique_updated] DEFAULT (sysutcdatetime()) NOT NULL,
    [deleted_at]  DATETIME2 (7)  NULL,
    CONSTRAINT [PK_clinique] PRIMARY KEY CLUSTERED ([clinique_id] ASC),
    CONSTRAINT [UQ_clinique_code] UNIQUE NONCLUSTERED ([code] ASC)
);


GO



/* =========================================================
   Triggers: soft delete (deleted_at) instead of physical DELETE
   ========================================================= */

CREATE   TRIGGER HIS.trg_clinique_soft_delete
ON HIS.clinique
INSTEAD OF DELETE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE c
    SET deleted_at = SYSUTCDATETIME(),
        updated_at = SYSUTCDATETIME()
    FROM HIS.clinique c
    INNER JOIN deleted d ON d.clinique_id = c.clinique_id
    WHERE c.deleted_at IS NULL;
END;

GO



/* =========================================================
   Triggers: updated_at auto on UPDATE
   ========================================================= */

CREATE   TRIGGER HIS.trg_clinique_updated_at
ON HIS.clinique
AFTER UPDATE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE c
    SET updated_at = SYSUTCDATETIME()
    FROM HIS.clinique c
    INNER JOIN inserted i ON i.clinique_id = c.clinique_id;
END;

GO

