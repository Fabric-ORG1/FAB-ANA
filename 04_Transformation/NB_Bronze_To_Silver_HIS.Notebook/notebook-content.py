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
# META           "id": "3bd67e25-ee48-489e-ad24-eb5d62ff0348"
# META         },
# META         {
# META           "id": "a3fa398c-7463-46ef-a2b8-22cb6a9023e3"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

# parameters
table_name = ""
primary_key = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ================================================
# NOTEBOOK FABRIC : BRONZE -> SILVER (MERGE)
# Compatible CI/CD PREPROD / PROD
# ================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
import json
import sys
import traceback
import notebookutils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------
# 1) PARAMETRES
# ------------------------------------------------
watermark_col = "updated_at"
bronze_schema = "dbo"
silver_schema = "dbo"
bronze_prefix = "brz_his_"
silver_prefix = "slv_his_"
bronze_lakehouse_name = "lh_bronze"

# valeurs injectées par la pipeline
table_name = table_name
primary_key = primary_key

if not table_name:
    raise Exception("Le paramètre 'table_name' est vide ou non transmis.")

if not primary_key:
    raise Exception("Le paramètre 'primary_key' est vide ou non transmis.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------
# 2) FONCTIONS UTILITAIRES
# ------------------------------------------------
def log_info(message: str):
    print(f"[INFO] {message}")

def log_warn(message: str):
    print(f"[WARN] {message}")

def log_error(message: str):
    print(f"[ERROR] {message}")

def fail(message: str):
    raise Exception(message)

def parse_primary_keys(primary_key_str: str):
    keys = [x.strip() for x in primary_key_str.split(",") if x.strip()]
    if not keys:
        fail("Aucune clé primaire fournie.")
    return keys

def table_exists(table_ref: str) -> bool:
    try:
        spark.table(table_ref).limit(1).collect()
        return True
    except Exception:
        return False

def path_is_delta(path: str) -> bool:
    try:
        return DeltaTable.isDeltaTable(spark, path)
    except Exception:
        return False

def build_merge_condition(target_alias: str, source_alias: str, keys: list[str]) -> str:
    return " AND ".join([f"{target_alias}.{k} = {source_alias}.{k}" for k in keys])

def get_latest_version(df, keys: list[str], watermark_col: str):
    order_cols = [F.col(watermark_col).desc_nulls_last()]

    if "created_at" in df.columns:
        order_cols.append(F.col("created_at").desc_nulls_last())

    # ordre supplémentaire de secours si présent
    if "deleted_at" in df.columns:
        order_cols.append(F.col("deleted_at").desc_nulls_last())

    w = Window.partitionBy(*keys).orderBy(*order_cols)

    return (
        df.withColumn("_rn", F.row_number().over(w))
          .filter(F.col("_rn") == 1)
          .drop("_rn")
    )

def align_source_to_target_schema(df_source, target_table_ref: str):
    """
    Si la table silver existe déjà, on aligne la source sur son schéma:
    - colonnes manquantes dans la source -> ajoutées à null
    - colonnes en trop dans la source -> ignorées
    - ordre des colonnes aligné sur la target
    """
    df_target = spark.table(target_table_ref)
    target_fields = df_target.schema.fields
    source_cols = set(df_source.columns)

    df_aligned = df_source
    for field in target_fields:
        if field.name not in source_cols:
            df_aligned = df_aligned.withColumn(field.name, F.lit(None).cast(field.dataType))

    return df_aligned.select([f.name for f in target_fields])

def build_metrics(table_name: str, bronze_table_ref: str, silver_table_ref: str,
                  bronze_count: int, latest_count: int, silver_count: int):
    metrics = {
        "table_name": table_name,
        "bronze_table_ref": bronze_table_ref,
        "silver_table_ref": silver_table_ref,
        "bronze_count": bronze_count,
        "latest_count": latest_count,
        "silver_count": silver_count
    }
    return metrics


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------
# 3) REFERENCES TABLES
# ------------------------------------------------
primary_keys = parse_primary_keys(primary_key)

bronze_table_name = f"{bronze_prefix}{table_name}"
silver_table_name = f"{silver_prefix}{table_name}"

# Bronze = lakehouse attaché
bronze_table_ref = f"{bronze_lakehouse_name}.{bronze_schema}.{bronze_table_name}"

# Silver = lakehouse par défaut du notebook
silver_table_ref = f"{silver_schema}.{silver_table_name}"

# Chemin physique silver dans le default lakehouse
silver_table_path = f"Tables/{silver_schema}/{silver_table_name}"

log_info(f"Bronze table ref : {bronze_table_ref}")
log_info(f"Silver table ref : {silver_table_ref}")
log_info(f"Silver table path: {silver_table_path}")
log_info(f"Primary keys     : {primary_keys}")
log_info(f"Watermark        : {watermark_col}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------
# 4) LECTURE BRONZE
# ------------------------------------------------
try:
    df_bronze = spark.read.table(bronze_table_ref)
except Exception as e:
    fail(f"Impossible de lire la table bronze : {bronze_table_ref} | {str(e)}")

bronze_columns = df_bronze.columns

for pk in primary_keys:
    if pk not in bronze_columns:
        fail(f"Clé primaire '{pk}' absente de la table bronze {bronze_table_ref}")

if watermark_col not in bronze_columns:
    fail(f"Colonne watermark '{watermark_col}' absente de la table bronze {bronze_table_ref}")

log_info(f"Colonnes bronze : {bronze_columns}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------
# 5) DEDUP : DERNIERE VERSION PAR CLE
# ------------------------------------------------
df_latest = get_latest_version(df_bronze, primary_keys, watermark_col)

# Colonne technique de chargement silver
if "silver_load_at" not in df_latest.columns:
    df_latest = df_latest.withColumn("silver_load_at", F.current_timestamp())

bronze_count = df_bronze.count()
latest_count = df_latest.count()

log_info(f"Nombre de lignes bronze : {bronze_count}")
log_info(f"Nombre de lignes latest : {latest_count}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------
# 6) CREATION SILVER SI ELLE N'EXISTE PAS
# ------------------------------------------------
silver_exists_by_name = table_exists(silver_table_ref)
silver_exists_by_path = path_is_delta(silver_table_path)

log_info(f"Silver existe par nom  ? {silver_exists_by_name}")
log_info(f"Silver existe par path ? {silver_exists_by_path}")

if not silver_exists_by_path:
    log_info("La table silver n'existe pas encore. Création initiale...")

    (
        df_latest.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(silver_table_path)
    )

    # Enregistrement dans le catalogue
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {silver_table_ref}
        USING DELTA
        LOCATION '{silver_table_path}'
    """)

    log_info(f"Table silver créée : {silver_table_ref}")

else:
    log_info(f"Table silver déjà présente : {silver_table_ref}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------
# 7) ALIGNEMENT SCHEMA SOURCE -> TARGET
# ------------------------------------------------
# Important si la silver a déjà été créée auparavant
# On aligne la source avec le schéma cible avant MERGE
df_source_for_merge = df_latest

if table_exists(silver_table_ref):
    df_source_for_merge = align_source_to_target_schema(df_latest, silver_table_ref)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------
# 8) MERGE VERS SILVER
# Silver = uniquement lignes actives
# ------------------------------------------------
merge_condition = build_merge_condition("tgt", "src", primary_keys)
silver_delta = DeltaTable.forPath(spark, silver_table_path)

all_columns = df_source_for_merge.columns
update_set = {c: f"src.{c}" for c in all_columns}
insert_set = {c: f"src.{c}" for c in all_columns}

has_deleted_at = "deleted_at" in df_source_for_merge.columns

log_info(f"Condition de merge : {merge_condition}")
log_info(f"Colonnes mergées   : {all_columns}")

merge_builder = (
    silver_delta.alias("tgt")
    .merge(
        df_source_for_merge.alias("src"),
        merge_condition
    )
)

if has_deleted_at:
    merge_builder = (
        merge_builder
        .whenMatchedDelete(
            condition="src.deleted_at IS NOT NULL"
        )
        .whenMatchedUpdate(
            condition=f"src.deleted_at IS NULL AND src.{watermark_col} >= tgt.{watermark_col}",
            set=update_set
        )
        .whenNotMatchedInsert(
            condition="src.deleted_at IS NULL",
            values=insert_set
        )
    )
else:
    merge_builder = (
        merge_builder
        .whenMatchedUpdate(
            condition=f"src.{watermark_col} >= tgt.{watermark_col}",
            set=update_set
        )
        .whenNotMatchedInsert(
            values=insert_set
        )
    )

merge_builder.execute()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------
# 9) CONTROLES POST-LOAD
# ------------------------------------------------
df_silver = spark.table(silver_table_ref)
silver_count = df_silver.count()

log_info(f"Nombre de lignes silver : {silver_count}")

if "deleted_at" in df_silver.columns:
    deleted_count = df_silver.filter(F.col("deleted_at").isNotNull()).count()
    log_info(f"Nombre de lignes soft-deleted en silver : {deleted_count}")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------
# 10) METRICS / SORTIE
# ------------------------------------------------
result = {
    "status": "Success",
    "table_name": table_name,
    "primary_key": primary_key,
    "bronze_table_ref": bronze_table_ref,
    "silver_table_ref": silver_table_ref,
    "bronze_count": bronze_count,
    "latest_count": latest_count,
    "rowsCopied": silver_count,
    "silver_count": silver_count,
    "error_message": None
}

result_json = json.dumps(result, default=str)

print("[RESULT]", result_json)

try:
    notebookutils.notebook.exit(result_json)
except Exception:
    pass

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
