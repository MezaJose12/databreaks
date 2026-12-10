-- =============================================================================
-- 03_views.sql - Vistas de PRESENTACIÓN con formato regional.
-- Datos de Nueva York en dólares; en Ecuador (dolarizado) se leen igual: $1,520.00
-- Las tablas guardan DECIMAL; aquí solo se da formato para mostrar.
-- =============================================================================
CREATE OR REPLACE VIEW `${catalog}`.`${schema}`.vw_revenue_by_service AS
SELECT
  service_type,
  format_number(COUNT(*), 0)                         AS total_trips,
  concat('$', format_number(SUM(total_amount), 2))   AS total_revenue,
  concat('$', format_number(AVG(total_amount), 2))   AS average_ticket,
  SUM(total_amount)                                  AS total_revenue_num   -- para ordenar
FROM `${catalog}`.`${schema}`.gold_trips_clean
GROUP BY service_type;

CREATE OR REPLACE VIEW `${catalog}`.`${schema}`.vw_quality_metrics_formatted AS
SELECT
  service_type, year, month,
  format_number(total_records, 0)                    AS total_records,
  format_number(valid_records, 0)                    AS valid_records,
  format_number(rejected_records, 0)                 AS rejected_records,
  format_number(duplicate_records, 0)                AS duplicate_records,
  format_number(null_critical_records, 0)            AS null_critical_records,
  format_number(suspicious_records, 0)               AS suspicious_records,
  concat(format_number(quality_percentage, 2), ' %') AS quality_percentage
FROM `${catalog}`.`${schema}`.quality_metrics_summary;

CREATE OR REPLACE VIEW `${catalog}`.`${schema}`.vw_daily_revenue_formatted AS
SELECT
  service_type,
  date_format(trip_date, 'yyyy-MM-dd')                    AS trip_date,
  format_number(total_trips, 0)                           AS total_trips,
  concat('$', format_number(total_revenue, 2))            AS total_revenue,
  concat('$', format_number(average_fare, 2))             AS average_fare,
  concat('$', format_number(average_tip, 2))              AS average_tip,
  concat(format_number(average_trip_distance, 2), ' mi')  AS average_trip_distance,
  concat(format_number(average_trip_duration, 2), ' min') AS average_trip_duration,
  format_number(rejected_records, 0)                      AS rejected_records,
  concat(format_number(quality_percentage, 2), ' %')      AS quality_percentage
FROM `${catalog}`.`${schema}`.gold_daily_revenue;

CREATE OR REPLACE VIEW `${catalog}`.`${schema}`.vw_location_performance_formatted AS
SELECT
  service_type,
  pickup_location_id, pickup_borough, pickup_zone,
  dropoff_location_id, dropoff_borough, dropoff_zone,
  format_number(total_trips, 0)                       AS total_trips,
  concat('$', format_number(total_revenue, 2))        AS total_revenue,
  concat('$', format_number(average_fare, 2))         AS average_fare,
  concat(format_number(average_distance, 2), ' mi')   AS average_distance,
  concat(format_number(average_duration, 2), ' min')  AS average_duration,
  format_number(suspicious_trip_count, 0)             AS suspicious_trip_count,
  total_revenue                                       AS total_revenue_num
FROM `${catalog}`.`${schema}`.gold_location_performance;

CREATE OR REPLACE VIEW `${catalog}`.`${schema}`.vw_rejections_by_rule AS
SELECT
  service_type, rejection_stage, rejection_rule,
  COUNT(*)                AS rejected_rows,
  COUNT(DISTINCT trip_id) AS distinct_trips,
  MIN(original_value)     AS example_original_value
FROM `${catalog}`.`${schema}`.quality_rejected_records
GROUP BY service_type, rejection_stage, rejection_rule;
