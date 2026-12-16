CREATE TABLE [HIS].[acte] (
    [acte_id]         BIGINT          IDENTITY (1, 1) NOT NULL,
    [sejour_id]       BIGINT          NOT NULL,
    [famille_acte_id] BIGINT          NULL,
    [code]            VARCHAR (60)    NOT NULL,
    [libelle]         NVARCHAR (250)  NOT NULL,
    [date_acte]       DATETIME2 (7)   NOT NULL,
    [quantite]        DECIMAL (18, 2) CONSTRAINT [DF_acte_quantite] DEFAULT ((1)) NOT NULL,
    [prix_unitaire]   DECIMAL (18, 2) CONSTRAINT [DF_acte_prix] DEFAULT ((0)) NOT NULL,
    [montant]         AS              ([quantite]*[prix_unitaire]) PERSISTED,
    [created_at]      DATETIME2 (7)   CONSTRAINT [DF_acte_created] DEFAULT (sysutcdatetime()) NOT NULL,
    [updated_at]      DATETIME2 (7)   CONSTRAINT [DF_acte_updated] DEFAULT (sysutcdatetime()) NOT NULL,
    [deleted_at]      DATETIME2 (7)   NULL,
    CONSTRAINT [PK_acte] PRIMARY KEY CLUSTERED ([acte_id] ASC),
    CONSTRAINT [FK_acte_famille_acte] FOREIGN KEY ([famille_acte_id]) REFERENCES [HIS].[famille_acte] ([famille_acte_id]),
    CONSTRAINT [FK_acte_sejour] FOREIGN KEY ([sejour_id]) REFERENCES [HIS].[sejour] ([sejour_id])
);


GO

CREATE NONCLUSTERED INDEX [IX_acte_sejour]
    ON [HIS].[acte]([sejour_id] ASC, [date_acte] ASC);


GO

CREATE NONCLUSTERED INDEX [IX_acte_watermark]
    ON [HIS].[acte]([updated_at] ASC)
    INCLUDE([deleted_at]);


GO


CREATE   TRIGGER HIS.trg_acte_soft_delete
ON HIS.acte
INSTEAD OF DELETE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE a
    SET deleted_at = SYSUTCDATETIME(),
        updated_at = SYSUTCDATETIME()
    FROM HIS.acte a
    INNER JOIN deleted d ON d.acte_id = a.acte_id
    WHERE a.deleted_at IS NULL;
END;

GO


CREATE   TRIGGER HIS.trg_acte_updated_at
ON HIS.acte
AFTER UPDATE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE a
    SET updated_at = SYSUTCDATETIME()
    FROM HIS.acte a
    INNER JOIN inserted i ON i.acte_id = a.acte_id;
END;

GO

