-- =============================================================================
-- 04_verification_queries.sql - Consultas de verificación (Databricks SQL)
-- Para ejecutarlas en el editor SQL de Databricks, primero:
--   USE CATALOG workspace;  USE SCHEMA nyc_tlc_etl;   (valores de config/etl_config.yaml)
-- Q1-Q3 son las obligatorias del caso con su texto exacto (Databricks SQL acepta LIMIT 20).
-- =============================================================================

-- Q1 (obligatoria) Ingresos por servicio
SELECT
  service_type,
  COUNT(*) AS total_trips,
  SUM(total_amount) AS total_revenue
FROM gold_trips_clean
GROUP BY service_type
ORDER BY total_revenue DESC;

-- Q2 (obligatoria) Calidad por servicio, año y mes
SELECT
  service_type,
  year,
  month,
  total_records,
  valid_records,
  rejected_records,
  quality_percentage
FROM quality_metrics_summary
ORDER BY year, month, service_type;

-- Q3 (obligatoria) Top 20 rutas por ingreso
SELECT
  pickup_location_id,
  dropoff_location_id,
  COUNT(*) AS total_trips,
  SUM(total_amount) AS total_revenue,
  AVG(trip_duration_minutes) AS avg_duration
FROM gold_trips_clean
GROUP BY pickup_location_id, dropoff_location_id
ORDER BY total_revenue DESC
LIMIT 20;

-- Q4 Conciliación: las agregaciones suman lo mismo que el detalle
SELECT
  (SELECT SUM(total_amount) FROM gold_trips_clean)           AS revenue_trips_clean,
  (SELECT SUM(total_revenue) FROM gold_daily_revenue)        AS revenue_daily,
  (SELECT SUM(total_revenue) FROM gold_location_performance) AS revenue_location;

-- Q5 Conciliación: total = válidos + rechazados (además lo exige ck_quality_reconciliation)
SELECT service_type, SUM(total_records) AS total, SUM(valid_records) AS validos, SUM(rejected_records) AS rechazados,
       SUM(total_records) - SUM(valid_records) - SUM(rejected_records) AS diferencia
FROM quality_metrics_summary GROUP BY service_type;

-- Q6 Archivos por categoría de recuperación
SELECT recovery_category, disposition, COUNT(*) AS archivos, SUM(records_integrated) AS integrados, SUM(records_lost) AS perdidos
FROM audit_file_inventory GROUP BY recovery_category, disposition ORDER BY archivos DESC;

-- Q7 Rechazos por regla (con un valor original de ejemplo)
SELECT * FROM vw_rejections_by_rule ORDER BY rejected_rows DESC LIMIT 30;

-- Q8 Idempotencia: ningún trip_id repetido
SELECT COUNT(*) AS filas, COUNT(DISTINCT trip_id) AS trip_ids_distintos FROM gold_trips_clean;

-- Q9 Historial de ejecuciones
SELECT process_id, phase, status, finished_at FROM audit_process_runs ORDER BY finished_at DESC;

-- Q10 Auditoría de Delta Lake: cada carga es una versión (permite volver atrás con VERSION AS OF)
DESCRIBE HISTORY gold_trips_clean;
