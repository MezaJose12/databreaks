-- =============================================================================
-- 02_constraints.sql - Restricciones CHECK de Delta Lake (se validan en cada escritura).
-- Si una carga futura las incumple, la escritura falla y la tabla queda como estaba.
-- Cada sentencia se ejecuta por separado: si la restricción ya existe se omite.
-- =============================================================================
ALTER TABLE `${catalog}`.`${schema}`.quality_metrics_summary
  ADD CONSTRAINT ck_quality_reconciliation CHECK (total_records = valid_records + rejected_records);

ALTER TABLE `${catalog}`.`${schema}`.gold_trips_clean
  ADD CONSTRAINT ck_trip_valid CHECK (trip_distance > 0 AND total_amount > 0 AND pickup_datetime <= dropoff_datetime);

ALTER TABLE `${catalog}`.`${schema}`.gold_daily_revenue
  ADD CONSTRAINT ck_daily_quality CHECK (quality_percentage BETWEEN 0 AND 100);
