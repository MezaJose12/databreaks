-- =============================================================================
-- 01_create_schema.sql - Esquema, Volume y tabla de historial (idempotente: IF NOT EXISTS)
-- ${catalog} y ${schema} se reemplazan con config/etl_config.yaml > database.
-- Las tablas de datos (gold_*, quality_*, audit_file_inventory, etl_rule_catalog) las crea
-- el notebook 04 con saveAsTable: su esquema sale del DataFrame validado.
-- =============================================================================
CREATE SCHEMA IF NOT EXISTS `${catalog}`.`${schema}`
  COMMENT 'Proyecto II Parcial - ETL NYC TLC (Grupo 03)';

CREATE VOLUME IF NOT EXISTS `${catalog}`.`${schema}`.`${volume}`
  COMMENT 'Capas raw, bronze, silver, gold, quarantine y audit en Parquet';

CREATE TABLE IF NOT EXISTS `${catalog}`.`${schema}`.audit_process_runs (
  process_id  STRING NOT NULL,
  phase       STRING NOT NULL,
  status      STRING NOT NULL,
  finished_at TIMESTAMP NOT NULL,
  details     STRING
) USING DELTA
  COMMENT 'Historial de ejecuciones: una fila por process_id y fase';
