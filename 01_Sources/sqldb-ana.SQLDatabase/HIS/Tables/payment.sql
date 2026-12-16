CREATE TABLE [HIS].[payment] (
    [payment_id]   BIGINT          IDENTITY (1, 1) NOT NULL,
    [sejour_id]    BIGINT          NOT NULL,
    [date_payment] DATETIME2 (7)   CONSTRAINT [DF_payment_date] DEFAULT (sysutcdatetime()) NOT NULL,
    [montant]      DECIMAL (18, 2) NOT NULL,
    [devise]       CHAR (3)        CONSTRAINT [DF_payment_devise] DEFAULT ('MAD') NOT NULL,
    [methode]      VARCHAR (30)    NULL,
    [reference]    VARCHAR (120)   NULL,
    [statut]       VARCHAR (30)    CONSTRAINT [DF_payment_statut] DEFAULT ('CAPTURED') NOT NULL,
    [created_at]   DATETIME2 (7)   CONSTRAINT [DF_payment_created] DEFAULT (sysutcdatetime()) NOT NULL,
    [updated_at]   DATETIME2 (7)   CONSTRAINT [DF_payment_updated] DEFAULT (sysutcdatetime()) NOT NULL,
    [deleted_at]   DATETIME2 (7)   NULL,
    CONSTRAINT [PK_payment] PRIMARY KEY CLUSTERED ([payment_id] ASC),
    CONSTRAINT [FK_payment_sejour] FOREIGN KEY ([sejour_id]) REFERENCES [HIS].[sejour] ([sejour_id])
);


GO

CREATE NONCLUSTERED INDEX [IX_payment_sejour]
    ON [HIS].[payment]([sejour_id] ASC, [date_payment] ASC);


GO

CREATE NONCLUSTERED INDEX [IX_payment_watermark]
    ON [HIS].[payment]([updated_at] ASC)
    INCLUDE([deleted_at]);


GO


CREATE   TRIGGER HIS.trg_payment_soft_delete
ON HIS.payment
INSTEAD OF DELETE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE p
    SET deleted_at = SYSUTCDATETIME(),
        updated_at = SYSUTCDATETIME()
    FROM HIS.payment p
    INNER JOIN deleted d ON d.payment_id = p.payment_id
    WHERE p.deleted_at IS NULL;
END;

GO


CREATE   TRIGGER HIS.trg_payment_updated_at
ON HIS.payment
AFTER UPDATE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE p
    SET updated_at = SYSUTCDATETIME()
    FROM HIS.payment p
    INNER JOIN inserted i ON i.payment_id = p.payment_id;
END;

GO

