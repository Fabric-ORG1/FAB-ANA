/* =========================================================
   Schema
   ========================================================= */
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'HIS')
    EXEC('CREATE SCHEMA HIS');
GO

/* =========================================================
   Helper: columns pattern
   - created_at: default now (UTC)
   - updated_at: default now (UTC) + updated by trigger
   - deleted_at: NULL until soft-delete
   ========================================================= */

/* =========================================================
   Tables
   ========================================================= */

-- 1) Clinique
CREATE TABLE HIS.clinique (
    clinique_id   BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_clinique PRIMARY KEY,
    code          VARCHAR(50) NOT NULL CONSTRAINT UQ_clinique_code UNIQUE,
    nom           NVARCHAR(200) NOT NULL,
    ville         NVARCHAR(120) NULL,
    pays          NVARCHAR(120) NULL,

    created_at    DATETIME2(7) NOT NULL CONSTRAINT DF_clinique_created DEFAULT SYSUTCDATETIME(),
    updated_at    DATETIME2(7) NOT NULL CONSTRAINT DF_clinique_updated DEFAULT SYSUTCDATETIME(),
    deleted_at    DATETIME2(7) NULL
);
GO

-- 2) Service
CREATE TABLE HIS.service (
    service_id    BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_service PRIMARY KEY,
    clinique_id   BIGINT NOT NULL,
    code          VARCHAR(50) NOT NULL,
    nom           NVARCHAR(200) NOT NULL,

    created_at    DATETIME2(7) NOT NULL CONSTRAINT DF_service_created DEFAULT SYSUTCDATETIME(),
    updated_at    DATETIME2(7) NOT NULL CONSTRAINT DF_service_updated DEFAULT SYSUTCDATETIME(),
    deleted_at    DATETIME2(7) NULL,

    CONSTRAINT FK_service_clinique FOREIGN KEY (clinique_id) REFERENCES HIS.clinique(clinique_id),
    CONSTRAINT UQ_service_clinique_code UNIQUE (clinique_id, code)
);
GO

-- 3) Médecin
CREATE TABLE HIS.medecin (
    medecin_id    BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_medecin PRIMARY KEY,
    service_id    BIGINT NULL,
    matricule     VARCHAR(60) NOT NULL CONSTRAINT UQ_medecin_matricule UNIQUE,
    prenom        NVARCHAR(120) NOT NULL,
    nom           NVARCHAR(120) NOT NULL,
    specialite    NVARCHAR(150) NULL,
    telephone     VARCHAR(30) NULL,
    email         VARCHAR(200) NULL,

    created_at    DATETIME2(7) NOT NULL CONSTRAINT DF_medecin_created DEFAULT SYSUTCDATETIME(),
    updated_at    DATETIME2(7) NOT NULL CONSTRAINT DF_medecin_updated DEFAULT SYSUTCDATETIME(),
    deleted_at    DATETIME2(7) NULL,

    CONSTRAINT FK_medecin_service FOREIGN KEY (service_id) REFERENCES HIS.service(service_id)
);
GO

-- 4) Patient
CREATE TABLE HIS.patient (
    patient_id    BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_patient PRIMARY KEY,
    ipp           VARCHAR(60) NOT NULL CONSTRAINT UQ_patient_ipp UNIQUE,  -- Identifiant patient
    cin           VARCHAR(60) NULL,                                       -- Identité (optionnel)
    prenom        NVARCHAR(120) NOT NULL,
    nom           NVARCHAR(120) NOT NULL,
    date_naissance DATE NULL,
    sexe          VARCHAR(20) NULL,                                       -- M/F/Autre...
    telephone     VARCHAR(30) NULL,
    email         VARCHAR(200) NULL,
    adresse       NVARCHAR(300) NULL,
    ville         NVARCHAR(120) NULL,
    pays          NVARCHAR(120) NULL,

    created_at    DATETIME2(7) NOT NULL CONSTRAINT DF_patient_created DEFAULT SYSUTCDATETIME(),
    updated_at    DATETIME2(7) NOT NULL CONSTRAINT DF_patient_updated DEFAULT SYSUTCDATETIME(),
    deleted_at    DATETIME2(7) NULL
);
GO

-- 5) Séjour
CREATE TABLE HIS.sejour (
    sejour_id     BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_sejour PRIMARY KEY,
    numero_sejour VARCHAR(80) NOT NULL CONSTRAINT UQ_sejour_num UNIQUE,
    patient_id    BIGINT NOT NULL,
    clinique_id   BIGINT NOT NULL,
    service_id    BIGINT NULL,
    medecin_id    BIGINT NULL,

    date_entree   DATETIME2(7) NOT NULL,
    date_sortie   DATETIME2(7) NULL,
    type_sejour   VARCHAR(30) NULL,   -- URGENCE / HOSPIT / CONSULT...
    statut        VARCHAR(30) NOT NULL CONSTRAINT DF_sejour_statut DEFAULT 'OUVERT', -- OUVERT/CLOTURE...

    created_at    DATETIME2(7) NOT NULL CONSTRAINT DF_sejour_created DEFAULT SYSUTCDATETIME(),
    updated_at    DATETIME2(7) NOT NULL CONSTRAINT DF_sejour_updated DEFAULT SYSUTCDATETIME(),
    deleted_at    DATETIME2(7) NULL,

    CONSTRAINT FK_sejour_patient  FOREIGN KEY (patient_id)  REFERENCES HIS.patient(patient_id),
    CONSTRAINT FK_sejour_clinique FOREIGN KEY (clinique_id) REFERENCES HIS.clinique(clinique_id),
    CONSTRAINT FK_sejour_service  FOREIGN KEY (service_id)  REFERENCES HIS.service(service_id),
    CONSTRAINT FK_sejour_medecin  FOREIGN KEY (medecin_id)  REFERENCES HIS.medecin(medecin_id)
);
GO

-- 6) Famille d'acte
CREATE TABLE HIS.famille_acte (
    famille_acte_id BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_famille_acte PRIMARY KEY,
    code            VARCHAR(50) NOT NULL CONSTRAINT UQ_famille_acte_code UNIQUE,
    libelle         NVARCHAR(200) NOT NULL,

    created_at      DATETIME2(7) NOT NULL CONSTRAINT DF_famacte_created DEFAULT SYSUTCDATETIME(),
    updated_at      DATETIME2(7) NOT NULL CONSTRAINT DF_famacte_updated DEFAULT SYSUTCDATETIME(),
    deleted_at      DATETIME2(7) NULL
);
GO

-- 7) Acte
CREATE TABLE HIS.acte (
    acte_id        BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_acte PRIMARY KEY,
    sejour_id      BIGINT NOT NULL,
    famille_acte_id BIGINT NULL,

    code           VARCHAR(60) NOT NULL,
    libelle        NVARCHAR(250) NOT NULL,
    date_acte      DATETIME2(7) NOT NULL,
    quantite       DECIMAL(18,2) NOT NULL CONSTRAINT DF_acte_quantite DEFAULT 1,
    prix_unitaire  DECIMAL(18,2) NOT NULL CONSTRAINT DF_acte_prix DEFAULT 0,
    montant        AS (quantite * prix_unitaire) PERSISTED,

    created_at     DATETIME2(7) NOT NULL CONSTRAINT DF_acte_created DEFAULT SYSUTCDATETIME(),
    updated_at     DATETIME2(7) NOT NULL CONSTRAINT DF_acte_updated DEFAULT SYSUTCDATETIME(),
    deleted_at     DATETIME2(7) NULL,

    CONSTRAINT FK_acte_sejour       FOREIGN KEY (sejour_id)       REFERENCES HIS.sejour(sejour_id),
    CONSTRAINT FK_acte_famille_acte FOREIGN KEY (famille_acte_id) REFERENCES HIS.famille_acte(famille_acte_id)
);
GO

-- 8) Payment
CREATE TABLE HIS.payment (
    payment_id     BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_payment PRIMARY KEY,
    sejour_id      BIGINT NOT NULL,

    date_payment   DATETIME2(7) NOT NULL CONSTRAINT DF_payment_date DEFAULT SYSUTCDATETIME(),
    montant        DECIMAL(18,2) NOT NULL,
    devise         CHAR(3) NOT NULL CONSTRAINT DF_payment_devise DEFAULT 'MAD',
    methode        VARCHAR(30) NULL,        -- CASH / CARD / TRANSFER / INSURANCE
    reference      VARCHAR(120) NULL,
    statut         VARCHAR(30) NOT NULL CONSTRAINT DF_payment_statut DEFAULT 'CAPTURED',

    created_at     DATETIME2(7) NOT NULL CONSTRAINT DF_payment_created DEFAULT SYSUTCDATETIME(),
    updated_at     DATETIME2(7) NOT NULL CONSTRAINT DF_payment_updated DEFAULT SYSUTCDATETIME(),
    deleted_at     DATETIME2(7) NULL,

    CONSTRAINT FK_payment_sejour FOREIGN KEY (sejour_id) REFERENCES HIS.sejour(sejour_id)
);
GO


/* =========================================================
   Triggers: updated_at auto on UPDATE
   ========================================================= */

CREATE OR ALTER TRIGGER HIS.trg_clinique_updated_at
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

CREATE OR ALTER TRIGGER HIS.trg_service_updated_at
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

CREATE OR ALTER TRIGGER HIS.trg_medecin_updated_at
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

CREATE OR ALTER TRIGGER HIS.trg_patient_updated_at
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

CREATE OR ALTER TRIGGER HIS.trg_sejour_updated_at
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

CREATE OR ALTER TRIGGER HIS.trg_famille_acte_updated_at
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

CREATE OR ALTER TRIGGER HIS.trg_acte_updated_at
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

CREATE OR ALTER TRIGGER HIS.trg_payment_updated_at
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


/* =========================================================
   Triggers: soft delete (deleted_at) instead of physical DELETE
   ========================================================= */

CREATE OR ALTER TRIGGER HIS.trg_clinique_soft_delete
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

CREATE OR ALTER TRIGGER HIS.trg_service_soft_delete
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

CREATE OR ALTER TRIGGER HIS.trg_medecin_soft_delete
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

CREATE OR ALTER TRIGGER HIS.trg_patient_soft_delete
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

CREATE OR ALTER TRIGGER HIS.trg_sejour_soft_delete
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

CREATE OR ALTER TRIGGER HIS.trg_famille_acte_soft_delete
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

CREATE OR ALTER TRIGGER HIS.trg_acte_soft_delete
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

CREATE OR ALTER TRIGGER HIS.trg_payment_soft_delete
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


/* =========================================================
   Indexes (watermark + FK joins)
   ========================================================= */
CREATE INDEX IX_patient_watermark ON HIS.patient (updated_at) INCLUDE (deleted_at);
CREATE INDEX IX_sejour_watermark  ON HIS.sejour  (updated_at) INCLUDE (deleted_at);
CREATE INDEX IX_acte_watermark    ON HIS.acte    (updated_at) INCLUDE (deleted_at);
CREATE INDEX IX_payment_watermark ON HIS.payment (updated_at) INCLUDE (deleted_at);

CREATE INDEX IX_sejour_patient ON HIS.sejour (patient_id, date_entree);
CREATE INDEX IX_acte_sejour    ON HIS.acte   (sejour_id, date_acte);
CREATE INDEX IX_payment_sejour ON HIS.payment(sejour_id, date_payment);
GO