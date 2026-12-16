UPDATE HIS.acte SET quantite = 3 where acte_id = 1

UPDATE HIS.acte
SET deleted_at = SYSUTCDATETIME()
WHERE acte_id = 3;


UPDATE ctl.pipeline_watermark
SET source_schema = 'HIS' 
WHERE source_schema = 'Bronze' ;
