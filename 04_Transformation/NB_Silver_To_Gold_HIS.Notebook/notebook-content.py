# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "a3fa398c-7463-46ef-a2b8-22cb6a9023e3",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "a216d164-e3bb-4b7e-b9e8-cde35c38dec8",
# META       "known_lakehouses": [
# META         {
# META           "id": "a3fa398c-7463-46ef-a2b8-22cb6a9023e3"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "fabcf80b-6224-431d-9ae2-6a6421f993e2",
# META       "known_warehouses": [
# META         {
# META           "id": "fabcf80b-6224-431d-9ae2-6a6421f993e2",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# =========================================================
# GOLD MODEL BUILD - HIS
# Dimensions + Facts
# Mode: OVERWRITE
# Source: SILVER (already filtered from deleted rows)
# =========================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import date, timedelta

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 1) PARAMETRES
# =========================================================
SILVER_DB = "dbo"      # A adapter si besoin
GOLD_DB   = "lh_gold"        # A adapter si besoin
GOLD_SCHEMA = "gold"         # A adapter si besoin

SILVER_PREFIX = "slv_his_"
WRITE_MODE = "overwrite"

DATE_START = "2020-01-01"
DATE_END   = "2035-12-31"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 2) FONCTIONS UTILITAIRES
# =========================================================
def fq_silver(table_name: str) -> str:
    return f"{SILVER_DB}.{SILVER_PREFIX}{table_name}"

def fq_gold(table_name: str) -> str:
    return f"{GOLD_DB}.{GOLD_SCHEMA}.{table_name}"

def write_delta_table(df, target_table: str, mode: str = "overwrite"):
    (
        df.write
        .format("delta")
        .mode(mode)
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )
    print(f"[OK] Written: {target_table}")

def add_surrogate_key(df, sk_name: str, order_cols: list):
    w = Window.orderBy(*[F.col(c) for c in order_cols])
    return df.withColumn(sk_name, F.row_number().over(w))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 3) CREATION DU SCHEMA GOLD
# =========================================================
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD_DB}.{GOLD_SCHEMA}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 4) LECTURE DES TABLES SILVER
# Silver est suppose deja propre (sans deleted)
# =========================================================
df_clinique = spark.read.table(fq_silver("clinique"))
df_service = spark.read.table(fq_silver("service"))
df_medecin = spark.read.table(fq_silver("medecin"))
df_patient = spark.read.table(fq_silver("patient"))
df_sejour = spark.read.table(fq_silver("sejour"))
df_famille_acte = spark.read.table(fq_silver("famille_acte"))
df_acte = spark.read.table(fq_silver("acte"))
df_payment = spark.read.table(fq_silver("payment"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 5) CONTROLES RAPIDES
# =========================================================
print("===== SILVER COUNTS =====")
print("clinique :", df_clinique.count())
print("service  :", df_service.count())
print("medecin  :", df_medecin.count())
print("patient  :", df_patient.count())
print("sejour   :", df_sejour.count())
print("fam_acte :", df_famille_acte.count())
print("acte     :", df_acte.count())
print("payment  :", df_payment.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 6) DIM_DATE
# =========================================================
start_date = date.fromisoformat(DATE_START)
end_date = date.fromisoformat(DATE_END)

dates = []
current = start_date
while current <= end_date:
    dates.append((current,))
    current += timedelta(days=1)

df_dim_date = spark.createDataFrame(dates, ["full_date"])

df_dim_date = (
    df_dim_date
    .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
    .withColumn("day", F.dayofmonth("full_date"))
    .withColumn("month", F.month("full_date"))
    .withColumn("month_name", F.date_format("full_date", "MMMM"))
    .withColumn("quarter", F.quarter("full_date"))
    .withColumn("year", F.year("full_date"))
    .withColumn("week_of_year", F.weekofyear("full_date"))
    .withColumn("day_of_week", F.date_format("full_date", "E"))
    .withColumn("is_weekend", F.when(F.dayofweek("full_date").isin([1, 7]), F.lit(1)).otherwise(F.lit(0)))
    .select(
        "date_key",
        "full_date",
        "day",
        "month",
        "month_name",
        "quarter",
        "year",
        "week_of_year",
        "day_of_week",
        "is_weekend"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 7) DIM_CLINIQUE
# Source: clinique(code, nom, ville, pays)
# =========================================================
df_dim_clinique = (
    df_clinique
    .select(
        "clinique_id",
        "code",
        "nom",
        "ville",
        "pays",
        "created_at",
        "updated_at"
    )
    .dropDuplicates(["clinique_id"])
)

df_dim_clinique = add_surrogate_key(df_dim_clinique, "clinique_key", ["clinique_id"])

df_dim_clinique = (
    df_dim_clinique
    .select(
        "clinique_key",
        "clinique_id",
        F.col("code").alias("clinique_code"),
        F.col("nom").alias("clinique_nom"),
        "ville",
        "pays",
        "created_at",
        "updated_at"
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 8) DIM_SERVICE
# Source: service(clinique_id, code, nom)
# =========================================================
df_dim_service = (
    df_service
    .select(
        "service_id",
        "clinique_id",
        "code",
        "nom",
        "created_at",
        "updated_at"
    )
    .dropDuplicates(["service_id"])
)

df_dim_service = add_surrogate_key(df_dim_service, "service_key", ["service_id"])

df_dim_service = (
    df_dim_service
    .select(
        "service_key",
        "service_id",
        "clinique_id",
        F.col("code").alias("service_code"),
        F.col("nom").alias("service_nom"),
        "created_at",
        "updated_at"
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 9) DIM_MEDECIN
# Source: medecin(service_id, matricule, prenom, nom, specialite)
# =========================================================
df_dim_medecin = (
    df_medecin
    .withColumn("nom_complet", F.concat_ws(" ", F.col("prenom"), F.col("nom")))
    .select(
        "medecin_id",
        "service_id",
        "matricule",
        "prenom",
        "nom",
        "nom_complet",
        "specialite",
        "telephone",
        "email",
        "created_at",
        "updated_at"
    )
    .dropDuplicates(["medecin_id"])
)

df_dim_medecin = add_surrogate_key(df_dim_medecin, "medecin_key", ["medecin_id"])

df_dim_medecin = (
    df_dim_medecin
    .select(
        "medecin_key",
        "medecin_id",
        "service_id",
        "matricule",
        "prenom",
        "nom",
        "nom_complet",
        "specialite",
        "telephone",
        "email",
        "created_at",
        "updated_at"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 10) DIM_PATIENT
# Source: patient(ipp, cin, prenom, nom, date_naissance, sexe, ville, pays)
# =========================================================
df_dim_patient = (
    df_patient
    .withColumn("nom_complet", F.concat_ws(" ", F.col("prenom"), F.col("nom")))
    .withColumn(
        "age",
        F.when(
            F.col("date_naissance").isNotNull(),
            F.floor(F.months_between(F.current_date(), F.col("date_naissance")) / 12)
        )
    )
    .withColumn(
        "tranche_age",
        F.when(F.col("age").isNull(), F.lit("Inconnu"))
         .when(F.col("age") < 18, F.lit("0-17"))
         .when((F.col("age") >= 18) & (F.col("age") <= 35), F.lit("18-35"))
         .when((F.col("age") >= 36) & (F.col("age") <= 50), F.lit("36-50"))
         .when((F.col("age") >= 51) & (F.col("age") <= 65), F.lit("51-65"))
         .otherwise(F.lit("65+"))
    )
    .select(
        "patient_id",
        "ipp",
        "cin",
        "prenom",
        "nom",
        "nom_complet",
        "date_naissance",
        "age",
        "tranche_age",
        "sexe",
        "telephone",
        "email",
        "adresse",
        "ville",
        "pays",
        "created_at",
        "updated_at"
    )
    .dropDuplicates(["patient_id"])
)

df_dim_patient = add_surrogate_key(df_dim_patient, "patient_key", ["patient_id"])

df_dim_patient = (
    df_dim_patient
    .select(
        "patient_key",
        "patient_id",
        "ipp",
        "cin",
        "prenom",
        "nom",
        "nom_complet",
        "date_naissance",
        "age",
        "tranche_age",
        "sexe",
        "telephone",
        "email",
        "adresse",
        "ville",
        "pays",
        "created_at",
        "updated_at"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 11) DIM_FAMILLE_ACTE
# Source: famille_acte(code, libelle)
# =========================================================
df_dim_famille_acte = (
    df_famille_acte
    .select(
        "famille_acte_id",
        "code",
        "libelle",
        "created_at",
        "updated_at"
    )
    .dropDuplicates(["famille_acte_id"])
)

df_dim_famille_acte = add_surrogate_key(df_dim_famille_acte, "famille_acte_key", ["famille_acte_id"])

df_dim_famille_acte = (
    df_dim_famille_acte
    .select(
        "famille_acte_key",
        "famille_acte_id",
        F.col("code").alias("famille_acte_code"),
        F.col("libelle").alias("famille_acte_libelle"),
        "created_at",
        "updated_at"
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 12) DIM_MODE_PAIEMENT
# Source: payment(methode, statut, devise)
# =========================================================
df_dim_mode_paiement = (
    df_payment
    .select(
        F.coalesce(F.col("methode"), F.lit("INCONNU")).alias("methode"),
        F.coalesce(F.col("statut"), F.lit("INCONNU")).alias("statut_payment"),
        F.coalesce(F.col("devise"), F.lit("INCONNU")).alias("devise")
    )
    .dropDuplicates()
)

df_dim_mode_paiement = add_surrogate_key(
    df_dim_mode_paiement,
    "mode_paiement_key",
    ["methode", "statut_payment", "devise"]
)

df_dim_mode_paiement = df_dim_mode_paiement.select(
    "mode_paiement_key",
    "methode",
    "statut_payment",
    "devise"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 13) DIM_TYPE_SEJOUR
# Source: sejour(type_sejour)
# =========================================================
df_dim_type_sejour = (
    df_sejour
    .select(F.coalesce(F.col("type_sejour"), F.lit("INCONNU")).alias("type_sejour"))
    .dropDuplicates()
)

df_dim_type_sejour = add_surrogate_key(df_dim_type_sejour, "type_sejour_key", ["type_sejour"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 14) DIM_STATUT_SEJOUR
# Source: sejour(statut)
# =========================================================
df_dim_statut_sejour = (
    df_sejour
    .select(F.coalesce(F.col("statut"), F.lit("INCONNU")).alias("statut_sejour"))
    .dropDuplicates()
)

df_dim_statut_sejour = add_surrogate_key(df_dim_statut_sejour, "statut_sejour_key", ["statut_sejour"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 15) DIM_SEJOUR
# Source: sejour(numero_sejour, patient_id, clinique_id, service_id, medecin_id...)
# =========================================================
df_dim_sejour = (
    df_sejour
    .select(
        "sejour_id",
        "numero_sejour",
        "patient_id",
        "clinique_id",
        "service_id",
        "medecin_id",
        "date_entree",
        "date_sortie",
        "type_sejour",
        "statut",
        "created_at",
        "updated_at"
    )
    .dropDuplicates(["sejour_id"])
)

df_dim_sejour = add_surrogate_key(df_dim_sejour, "sejour_key", ["sejour_id"])

df_dim_sejour = (
    df_dim_sejour
    .select(
        "sejour_key",
        "sejour_id",
        "numero_sejour",
        "patient_id",
        "clinique_id",
        "service_id",
        "medecin_id",
        "date_entree",
        "date_sortie",
        "type_sejour",
        "statut",
        "created_at",
        "updated_at"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 16) ECRITURE DES DIMENSIONS
# =========================================================
write_delta_table(df_dim_date, fq_gold("dim_date"), WRITE_MODE)
write_delta_table(df_dim_clinique, fq_gold("dim_clinique"), WRITE_MODE)
write_delta_table(df_dim_service, fq_gold("dim_service"), WRITE_MODE)
write_delta_table(df_dim_medecin, fq_gold("dim_medecin"), WRITE_MODE)
write_delta_table(df_dim_patient, fq_gold("dim_patient"), WRITE_MODE)
write_delta_table(df_dim_famille_acte, fq_gold("dim_famille_acte"), WRITE_MODE)
write_delta_table(df_dim_mode_paiement, fq_gold("dim_mode_paiement"), WRITE_MODE)
write_delta_table(df_dim_type_sejour, fq_gold("dim_type_sejour"), WRITE_MODE)
write_delta_table(df_dim_statut_sejour, fq_gold("dim_statut_sejour"), WRITE_MODE)
write_delta_table(df_dim_sejour, fq_gold("dim_sejour"), WRITE_MODE)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 17) RELECTURE DES DIMENSIONS POUR JOINTURES FACTS
# =========================================================
dim_clinique = spark.read.table(fq_gold("dim_clinique"))
dim_service = spark.read.table(fq_gold("dim_service"))
dim_medecin = spark.read.table(fq_gold("dim_medecin"))
dim_patient = spark.read.table(fq_gold("dim_patient"))
dim_famille_acte = spark.read.table(fq_gold("dim_famille_acte"))
dim_mode_paiement = spark.read.table(fq_gold("dim_mode_paiement"))
dim_type_sejour = spark.read.table(fq_gold("dim_type_sejour"))
dim_statut_sejour = spark.read.table(fq_gold("dim_statut_sejour"))
dim_sejour = spark.read.table(fq_gold("dim_sejour"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 18) BRIDGE SEJOUR
# Sert a recuperer toutes les cles de dimensions a partir du sejour
# =========================================================
bridge_sejour = (
    df_sejour.alias("s")
    .join(dim_patient.alias("dp"), F.col("s.patient_id") == F.col("dp.patient_id"), "left")
    .join(dim_clinique.alias("dc"), F.col("s.clinique_id") == F.col("dc.clinique_id"), "left")
    .join(dim_service.alias("ds"), F.col("s.service_id") == F.col("ds.service_id"), "left")
    .join(dim_medecin.alias("dm"), F.col("s.medecin_id") == F.col("dm.medecin_id"), "left")
    .join(dim_sejour.alias("dsej"), F.col("s.sejour_id") == F.col("dsej.sejour_id"), "left")
    .select(
        F.col("s.sejour_id"),
        F.col("s.patient_id"),
        F.col("s.clinique_id"),
        F.col("s.service_id"),
        F.col("s.medecin_id"),
        F.col("dp.patient_key"),
        F.col("dc.clinique_key"),
        F.col("ds.service_key"),
        F.col("dm.medecin_key"),
        F.col("dsej.sejour_key"),
        F.col("s.date_entree"),
        F.col("s.date_sortie"),
        F.col("s.type_sejour"),
        F.col("s.statut")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 19) FACT_SEJOUR
# Grain = 1 ligne par sejour
# =========================================================
df_fact_sejour = (
    bridge_sejour.alias("b")
    .join(
        dim_type_sejour.alias("dts"),
        F.coalesce(F.col("b.type_sejour"), F.lit("INCONNU")) == F.col("dts.type_sejour"),
        "left"
    )
    .join(
        dim_statut_sejour.alias("dss"),
        F.coalesce(F.col("b.statut"), F.lit("INCONNU")) == F.col("dss.statut_sejour"),
        "left"
    )
    .withColumn("date_entree_key", F.date_format(F.to_date("date_entree"), "yyyyMMdd").cast("int"))
    .withColumn("date_sortie_key", F.date_format(F.to_date("date_sortie"), "yyyyMMdd").cast("int"))
    .withColumn(
        "duree_sejour_jours",
        F.when(
            F.col("date_sortie").isNotNull(),
            F.datediff(F.to_date("date_sortie"), F.to_date("date_entree"))
        ).otherwise(F.datediff(F.current_date(), F.to_date("date_entree")))
    )
    .withColumn("nb_sejours", F.lit(1))
    .withColumn("nb_sejours_ouverts", F.when(F.upper(F.col("b.statut")) == "OUVERT", F.lit(1)).otherwise(F.lit(0)))
    .withColumn(
        "nb_sejours_clotures",
        F.when(F.upper(F.col("b.statut")).isin("CLOTURE", "CLOTURÉ", "CLOSED"), F.lit(1)).otherwise(F.lit(0))
    )
    .select(
        F.col("b.sejour_key"),
        F.col("b.sejour_id"),
        "date_entree_key",
        "date_sortie_key",
        F.col("b.patient_key"),
        F.col("b.clinique_key"),
        F.col("b.service_key"),
        F.col("b.medecin_key"),
        F.col("dts.type_sejour_key"),
        F.col("dss.statut_sejour_key"),
        "duree_sejour_jours",
        "nb_sejours",
        "nb_sejours_ouverts",
        "nb_sejours_clotures"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 20) FACT_ACTE
# Grain = 1 ligne par acte
# Source: acte(sejour_id, famille_acte_id, code, libelle, date_acte, quantite, prix_unitaire, montant)
# =========================================================
df_fact_acte = (
    df_acte.alias("a")
    .join(bridge_sejour.alias("b"), F.col("a.sejour_id") == F.col("b.sejour_id"), "left")
    .join(dim_famille_acte.alias("dfa"), F.col("a.famille_acte_id") == F.col("dfa.famille_acte_id"), "left")
    .withColumn("date_acte_key", F.date_format(F.to_date("a.date_acte"), "yyyyMMdd").cast("int"))
    .withColumn("nb_actes", F.lit(1))
    .withColumn("montant_acte", F.coalesce(F.col("a.montant"), F.col("a.quantite") * F.col("a.prix_unitaire")))
    .select(
        F.col("a.acte_id"),
        F.col("b.sejour_key"),
        F.col("a.sejour_id"),
        "date_acte_key",
        F.col("b.patient_key"),
        F.col("b.clinique_key"),
        F.col("b.service_key"),
        F.col("b.medecin_key"),
        F.col("dfa.famille_acte_key"),
        F.col("a.code").alias("acte_code"),
        F.col("a.libelle").alias("acte_libelle"),
        F.col("a.quantite"),
        F.col("a.prix_unitaire"),
        F.col("montant_acte"),
        "nb_actes"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 21) FACT_PAYMENT
# Grain = 1 ligne par payment
# Source: payment(sejour_id, date_payment, montant, devise, methode, reference, statut)
# =========================================================
df_fact_payment = (
    df_payment.alias("p")
    .join(bridge_sejour.alias("b"), F.col("p.sejour_id") == F.col("b.sejour_id"), "left")
    .join(
        dim_mode_paiement.alias("dmp"),
        (
            (F.coalesce(F.col("p.methode"), F.lit("INCONNU")) == F.col("dmp.methode")) &
            (F.coalesce(F.col("p.statut"), F.lit("INCONNU")) == F.col("dmp.statut_payment")) &
            (F.coalesce(F.col("p.devise"), F.lit("INCONNU")) == F.col("dmp.devise"))
        ),
        "left"
    )
    .withColumn("date_payment_key", F.date_format(F.to_date("p.date_payment"), "yyyyMMdd").cast("int"))
    .withColumn("nb_payments", F.lit(1))
    .withColumn("montant_payment", F.col("p.montant"))
    .select(
        F.col("p.payment_id"),
        F.col("b.sejour_key"),
        F.col("p.sejour_id"),
        "date_payment_key",
        F.col("b.patient_key"),
        F.col("b.clinique_key"),
        F.col("b.service_key"),
        F.col("b.medecin_key"),
        F.col("dmp.mode_paiement_key"),
        F.col("p.reference").alias("payment_reference"),
        "montant_payment",
        "nb_payments"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 22) ECRITURE DES FACTS
# =========================================================
write_delta_table(df_fact_sejour, fq_gold("fact_sejour"), WRITE_MODE)
write_delta_table(df_fact_acte, fq_gold("fact_acte"), WRITE_MODE)
write_delta_table(df_fact_payment, fq_gold("fact_payment"), WRITE_MODE)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =========================================================
# 23) CONTROLES FINAUX
# =========================================================
print("===== GOLD COUNTS =====")
print("dim_date          :", spark.read.table(fq_gold("dim_date")).count())
print("dim_clinique      :", spark.read.table(fq_gold("dim_clinique")).count())
print("dim_service       :", spark.read.table(fq_gold("dim_service")).count())
print("dim_medecin       :", spark.read.table(fq_gold("dim_medecin")).count())
print("dim_patient       :", spark.read.table(fq_gold("dim_patient")).count())
print("dim_famille_acte  :", spark.read.table(fq_gold("dim_famille_acte")).count())
print("dim_mode_paiement :", spark.read.table(fq_gold("dim_mode_paiement")).count())
print("dim_type_sejour   :", spark.read.table(fq_gold("dim_type_sejour")).count())
print("dim_statut_sejour :", spark.read.table(fq_gold("dim_statut_sejour")).count())
print("dim_sejour        :", spark.read.table(fq_gold("dim_sejour")).count())
print("fact_sejour       :", spark.read.table(fq_gold("fact_sejour")).count())
print("fact_acte         :", spark.read.table(fq_gold("fact_acte")).count())
print("fact_payment      :", spark.read.table(fq_gold("fact_payment")).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("===== SAMPLE FACT_SEJOUR =====")
display(spark.read.table(fq_gold("fact_sejour")).limit(10))

print("===== SAMPLE FACT_ACTE =====")
display(spark.read.table(fq_gold("fact_acte")).limit(10))

print("===== SAMPLE FACT_PAYMENT =====")
display(spark.read.table(fq_gold("fact_payment")).limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
