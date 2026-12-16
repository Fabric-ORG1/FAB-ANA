CREATE TABLE [HIS].[patient] (
    [patient_id]     BIGINT         IDENTITY (1, 1) NOT NULL,
    [ipp]            VARCHAR (60)   NOT NULL,
    [cin]            VARCHAR (60)   NULL,
    [prenom]         NVARCHAR (120) NOT NULL,
    [nom]            NVARCHAR (120) NOT NULL,
    [date_naissance] DATE           NULL,
    [sexe]           VARCHAR (20)   NULL,
    [telephone]      VARCHAR (30)   NULL,
    [email]          VARCHAR (200)  NULL,
    [adresse]        NVARCHAR (300) NULL,
    [ville]          NVARCHAR (120) NULL,
    [pays]           NVARCHAR (120) NULL,
    [created_at]     DATETIME2 (7)  CONSTRAINT [DF_patient_created] DEFAULT (sysutcdatetime()) NOT NULL,
    [updated_at]     DATETIME2 (7)  CONSTRAINT [DF_patient_updated] DEFAULT (sysutcdatetime()) NOT NULL,
    [deleted_at]     DATETIME2 (7)  NULL,
    CONSTRAINT [PK_patient] PRIMARY KEY CLUSTERED ([patient_id] ASC),
    CONSTRAINT [UQ_patient_ipp] UNIQUE NONCLUSTERED ([ipp] ASC)
);


GO

CREATE NONCLUSTERED INDEX [IX_patient_watermark]
    ON [HIS].[patient]([updated_at] ASC)
    INCLUDE([deleted_at]);


GO


CREATE   TRIGGER HIS.trg_patient_soft_delete
ON HIS.patient
INSTEAD OF DELETE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE p
    SET deleted_at = SYSUTCDATETIME(),
        updated_at = SYSUTCDATETIME()
    FROM HIS.patient p
    INNER JOIN deleted d ON d.patient_id = p.patient_id
    WHERE p.deleted_at IS NULL;
END;

GO


CREATE   TRIGGER HIS.trg_patient_updated_at
ON HIS.patient
AFTER UPDATE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE p
    SET updated_at = SYSUTCDATETIME()
    FROM HIS.patient p
    INNER JOIN inserted i ON i.patient_id = p.patient_id;
END;

GO

