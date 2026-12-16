IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'ctl')
    EXEC('CREATE SCHEMA ctl');
GO

IF OBJECT_ID('ctl.pipeline_watermark', 'U') IS NULL
BEGIN
    CREATE TABLE ctl.pipeline_watermark (
        pipeline_name     VARCHAR(100) NOT NULL,
        source_schema     VARCHAR(50)  NOT NULL,
        source_table      VARCHAR(100) NOT NULL,
        watermark_column  VARCHAR(50)  NOT NULL DEFAULT 'updated_at',
        last_watermark    DATETIME2(7) NOT NULL,
        last_success_at   DATETIME2(7) NULL,
        CONSTRAINT PK_pipeline_watermark
            PRIMARY KEY (pipeline_name, source_schema, source_table)
    );
END;
GO

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_sql_to_bronze','HIS','clinique','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_sql_to_bronze' AND source_schema='HIS' AND source_table='clinique'
);

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_sql_to_bronze','HIS','service','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_sql_to_bronze' AND source_schema='HIS' AND source_table='service'
);

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_sql_to_bronze','HIS','medecin','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_sql_to_bronze' AND source_schema='HIS' AND source_table='medecin'
);

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_sql_to_bronze','HIS','patient','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_sql_to_bronze' AND source_schema='HIS' AND source_table='patient'
);

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_sql_to_bronze','HIS','sejour','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_sql_to_bronze' AND source_schema='HIS' AND source_table='sejour'
);

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_sql_to_bronze','HIS','famille_acte','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_sql_to_bronze' AND source_schema='HIS' AND source_table='famille_acte'
);

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_sql_to_bronze','HIS','acte','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_sql_to_bronze' AND source_schema='HIS' AND source_table='acte'
);

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_sql_to_bronze','HIS','payment','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_sql_to_bronze' AND source_schema='HIS' AND source_table='payment'
);

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_bronze_to_silver','HIS','clinique','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_bronze_to_silver' AND source_schema='HIS' AND source_table='clinique'
);

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_bronze_to_silver','HIS','service','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_bronze_to_silver' AND source_schema='HIS' AND source_table='service'
);

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_bronze_to_silver','HIS','medecin','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_bronze_to_silver' AND source_schema='HIS' AND source_table='medecin'
);

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_bronze_to_silver','HIS','patient','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_bronze_to_silver' AND source_schema='HIS' AND source_table='patient'
);

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_bronze_to_silver','HIS','sejour','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_bronze_to_silver' AND source_schema='HIS' AND source_table='sejour'
);

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_bronze_to_silver','HIS','famille_acte','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_bronze_to_silver' AND source_schema='HIS' AND source_table='famille_acte'
);

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_bronze_to_silver','HIS','acte','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_bronze_to_silver' AND source_schema='HIS' AND source_table='acte'
);

INSERT INTO ctl.pipeline_watermark
(pipeline_name, source_schema, source_table, watermark_column, last_watermark, last_success_at)
SELECT 'pl_ingest_his_bronze_to_silver','HIS','payment','updated_at','1900-01-01T00:00:00',NULL
WHERE NOT EXISTS (
    SELECT 1 FROM ctl.pipeline_watermark
    WHERE pipeline_name='pl_ingest_his_bronze_to_silver' AND source_schema='HIS' AND source_table='payment'
);



GO