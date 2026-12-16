CREATE TABLE [HIS].[sejour] (
    [sejour_id]     BIGINT        IDENTITY (1, 1) NOT NULL,
    [numero_sejour] VARCHAR (80)  NOT NULL,
    [patient_id]    BIGINT        NOT NULL,
    [clinique_id]   BIGINT        NOT NULL,
    [service_id]    BIGINT        NULL,
    [medecin_id]    BIGINT        NULL,
    [date_entree]   DATETIME2 (7) NOT NULL,
    [date_sortie]   DATETIME2 (7) NULL,
    [type_sejour]   VARCHAR (30)  NULL,
    [statut]        VARCHAR (30)  CONSTRAINT [DF_sejour_statut] DEFAULT ('OUVERT') NOT NULL,
    [created_at]    DATETIME2 (7) CONSTRAINT [DF_sejour_created] DEFAULT (sysutcdatetime()) NOT NULL,
    [updated_at]    DATETIME2 (7) CONSTRAINT [DF_sejour_updated] DEFAULT (sysutcdatetime()) NOT NULL,
    [deleted_at]    DATETIME2 (7) NULL,
    CONSTRAINT [PK_sejour] PRIMARY KEY CLUSTERED ([sejour_id] ASC),
    CONSTRAINT [FK_sejour_clinique] FOREIGN KEY ([clinique_id]) REFERENCES [HIS].[clinique] ([clinique_id]),
    CONSTRAINT [FK_sejour_medecin] FOREIGN KEY ([medecin_id]) REFERENCES [HIS].[medecin] ([medecin_id]),
    CONSTRAINT [FK_sejour_patient] FOREIGN KEY ([patient_id]) REFERENCES [HIS].[patient] ([patient_id]),
    CONSTRAINT [FK_sejour_service] FOREIGN KEY ([service_id]) REFERENCES [HIS].[service] ([service_id]),
    CONSTRAINT [UQ_sejour_num] UNIQUE NONCLUSTERED ([numero_sejour] ASC)
);


GO

CREATE NONCLUSTERED INDEX [IX_sejour_patient]
    ON [HIS].[sejour]([patient_id] ASC, [date_entree] ASC);


GO

CREATE NONCLUSTERED INDEX [IX_sejour_watermark]
    ON [HIS].[sejour]([updated_at] ASC)
    INCLUDE([deleted_at]);


GO


CREATE   TRIGGER HIS.trg_sejour_soft_delete
ON HIS.sejour
INSTEAD OF DELETE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE s
    SET deleted_at = SYSUTCDATETIME(),
        updated_at = SYSUTCDATETIME()
    FROM HIS.sejour s
    INNER JOIN deleted d ON d.sejour_id = s.sejour_id
    WHERE s.deleted_at IS NULL;
END;

GO


CREATE   TRIGGER HIS.trg_sejour_updated_at
ON HIS.sejour
AFTER UPDATE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE s
    SET updated_at = SYSUTCDATETIME()
    FROM HIS.sejour s
    INNER JOIN inserted i ON i.sejour_id = s.sejour_id;
END;

GO

