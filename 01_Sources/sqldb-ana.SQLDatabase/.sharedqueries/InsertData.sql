-- =========================================
-- INSERT IDPOTENT HIS (rejouable sans erreur)
-- =========================================

-- =========================
-- CLINIQUE
-- =========================
INSERT INTO HIS.clinique (code, nom, ville, pays)
SELECT v.code, v.nom, v.ville, v.pays
FROM (
    VALUES
    ('CLIN-PR-01','Clinique Centrale Casa','Casablanca','Maroc'),
    ('CLIN-PR-02','Clinique Rabat Premium','Rabat','Maroc'),
    ('CLIN-PR-03','Clinique Fes Santé','Fes','Maroc'),
    ('CLIN-PR-04','Clinique Tanger Nord','Tanger','Maroc'),
    ('CLIN-PR-05','Clinique Agadir Océan','Agadir','Maroc')
) v(code, nom, ville, pays)
WHERE NOT EXISTS (
    SELECT 1
    FROM HIS.clinique c
    WHERE c.code = v.code
);

-- =========================
-- SERVICE
-- =========================
INSERT INTO HIS.service (clinique_id, code, nom)
SELECT c.clinique_id, v.code, v.nom
FROM (
    VALUES
    ('CLIN-PR-01','SRV-PR-URG','Urgence'),
    ('CLIN-PR-02','SRV-PR-CAR','Cardiologie'),
    ('CLIN-PR-03','SRV-PR-ORT','Orthopedie'),
    ('CLIN-PR-04','SRV-PR-PED','Pediatrie'),
    ('CLIN-PR-05','SRV-PR-DER','Dermatologie')
) v(clinique_code, code, nom)
JOIN HIS.clinique c
    ON c.code = v.clinique_code
WHERE NOT EXISTS (
    SELECT 1
    FROM HIS.service s
    WHERE s.clinique_id = c.clinique_id
      AND s.code = v.code
);

-- =========================
-- MEDECIN
-- =========================
INSERT INTO HIS.medecin (matricule, nom, prenom, specialite)
SELECT v.matricule, v.nom, v.prenom, v.specialite
FROM (
    VALUES
    ('MED-PR-101','Alaoui','Karim','Urgentiste'),
    ('MED-PR-102','Bennani','Sara','Cardiologue'),
    ('MED-PR-103','El Idrissi','Youssef','Orthopediste'),
    ('MED-PR-104','Tazi','Nadia','Pediatre'),
    ('MED-PR-105','Benali','Hicham','Dermatologue')
) v(matricule, nom, prenom, specialite)
WHERE NOT EXISTS (
    SELECT 1
    FROM HIS.medecin m
    WHERE m.matricule = v.matricule
);

-- =========================
-- PATIENT
-- =========================
INSERT INTO HIS.patient (ipp, cin, prenom, nom, date_naissance, sexe, telephone, email, ville, pays)
SELECT v.ipp, v.cin, v.prenom, v.nom, v.date_naissance, v.sexe, v.telephone, v.email, v.ville, v.pays
FROM (
    VALUES
    ('PR-IPP-1001','AA111111','Fatima','Zahra',CAST('1978-03-12' AS date),'F','+212610000001','fatima.zahra@mail.ma','Casablanca','Maroc'),
    ('PR-IPP-1002','BB222222','Omar','Tazi',CAST('1992-11-25' AS date),'M','+212610000002','omar.tazi@mail.ma','Rabat','Maroc'),
    ('PR-IPP-1003','CC333333','Salma','Idrissi',CAST('2015-07-08' AS date),'F','+212610000003','salma.idrissi@mail.ma','Rabat','Maroc'),
    ('PR-IPP-1004','DD444444','Hamza','El Fassi',CAST('1988-09-30' AS date),'M','+212610000004','hamza.fassi@mail.ma','Fes','Maroc'),
    ('PR-IPP-1005','EE555555','Noura','Benomar',CAST('2001-01-19' AS date),'F','+212610000005','noura.benomar@mail.ma','Agadir','Maroc')
) v(ipp, cin, prenom, nom, date_naissance, sexe, telephone, email, ville, pays)
WHERE NOT EXISTS (
    SELECT 1
    FROM HIS.patient p
    WHERE p.ipp = v.ipp
);

-- =========================
-- FAMILLE ACTE
-- =========================
INSERT INTO HIS.famille_acte (code, libelle)
SELECT v.code, v.libelle
FROM (
    VALUES
    ('FA-PR-01','Consultation'),
    ('FA-PR-02','Radiologie'),
    ('FA-PR-03','Laboratoire'),
    ('FA-PR-04','Chirurgie'),
    ('FA-PR-05','Hospitalisation')
) v(code, libelle)
WHERE NOT EXISTS (
    SELECT 1
    FROM HIS.famille_acte f
    WHERE f.code = v.code
);

-- =========================
-- SEJOUR
-- =========================
INSERT INTO HIS.sejour
(numero_sejour, patient_id, clinique_id, service_id, medecin_id, date_entree, type_sejour)
SELECT
    v.numero_sejour,
    p.patient_id,
    c.clinique_id,
    s.service_id,
    m.medecin_id,
    DATEADD(DAY, v.nb_jours, SYSUTCDATETIME()),
    v.type_sejour
FROM (
    VALUES
    ('PR-SEJ-9001','PR-IPP-1001','CLIN-PR-01','SRV-PR-URG','MED-PR-101',-1,'URGENCE'),
    ('PR-SEJ-9002','PR-IPP-1002','CLIN-PR-02','SRV-PR-CAR','MED-PR-102',-2,'CONSULT'),
    ('PR-SEJ-9003','PR-IPP-1004','CLIN-PR-03','SRV-PR-ORT','MED-PR-103',-3,'HOSPIT'),
    ('PR-SEJ-9004','PR-IPP-1003','CLIN-PR-04','SRV-PR-PED','MED-PR-104',-4,'CONSULT'),
    ('PR-SEJ-9005','PR-IPP-1005','CLIN-PR-05','SRV-PR-DER','MED-PR-105',-5,'CONSULT')
) v(numero_sejour, ipp, clinique_code, service_code, matricule, nb_jours, type_sejour)
JOIN HIS.patient p
    ON p.ipp = v.ipp
JOIN HIS.clinique c
    ON c.code = v.clinique_code
JOIN HIS.service s
    ON s.code = v.service_code
   AND s.clinique_id = c.clinique_id
JOIN HIS.medecin m
    ON m.matricule = v.matricule
WHERE NOT EXISTS (
    SELECT 1
    FROM HIS.sejour sj
    WHERE sj.numero_sejour = v.numero_sejour
);

-- =========================
-- ACTE
-- =========================
INSERT INTO HIS.acte (sejour_id, famille_acte_id, code, libelle, date_acte, quantite, prix_unitaire)
SELECT
    s.sejour_id,
    f.famille_acte_id,
    v.code,
    v.libelle,
    SYSUTCDATETIME(),
    v.quantite,
    v.prix_unitaire
FROM (
    VALUES
    ('PR-SEJ-9001','FA-PR-01','ACT-PR-2001','Consultation urgence',1,450),
    ('PR-SEJ-9002','FA-PR-01','ACT-PR-2002','ECG + interprétation',1,500),
    ('PR-SEJ-9003','FA-PR-02','ACT-PR-2003','Radio membre inférieur',1,650),
    ('PR-SEJ-9004','FA-PR-03','ACT-PR-2004','Bilan sanguin',1,220),
    ('PR-SEJ-9005','FA-PR-01','ACT-PR-2005','Consultation dermatologie',1,380)
) v(numero_sejour, famille_code, code, libelle, quantite, prix_unitaire)
JOIN HIS.sejour s
    ON s.numero_sejour = v.numero_sejour
JOIN HIS.famille_acte f
    ON f.code = v.famille_code
WHERE NOT EXISTS (
    SELECT 1
    FROM HIS.acte a
    WHERE a.code = v.code
);

-- =========================
-- PAYMENT
-- =========================
INSERT INTO HIS.payment (sejour_id, montant, devise, methode, reference, statut)
SELECT
    s.sejour_id,
    v.montant,
    v.devise,
    v.methode,
    v.reference,
    v.statut
FROM (
    VALUES
    ('PR-SEJ-9001',450,'MAD','CARD','PR-PAY-9001','CAPTURED'),
    ('PR-SEJ-9002',500,'MAD','TRANSFER','PR-PAY-9002','CAPTURED'),
    ('PR-SEJ-9003',650,'MAD','CARD','PR-PAY-9003','CAPTURED'),
    ('PR-SEJ-9004',220,'MAD','CASH','PR-PAY-9004','CAPTURED'),
    ('PR-SEJ-9005',380,'MAD','CARD','PR-PAY-9005','CAPTURED')
) v(numero_sejour, montant, devise, methode, reference, statut)
JOIN HIS.sejour s
    ON s.numero_sejour = v.numero_sejour
WHERE NOT EXISTS (
    SELECT 1
    FROM HIS.payment p
    WHERE p.reference = v.reference
);