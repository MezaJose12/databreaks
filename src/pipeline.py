"""
pipeline.py - Orquestador del ETL por fases.

Los notebooks ejecutan estos mismos pasos celda por celda (para mostrar la evidencia);
este módulo permite correr todo de una vez y demostrar idempotencia:

    python -m src.pipeline --config config/etl_config.yaml --phases 1 2 3 [--no-download]
"""
import os
import json
import argparse

from . import utils, extract, schema_recovery, quality_rules, transformations

ZONE_SCHEMA = "LocationID INT, Borough STRING, Zone STRING, service_zone STRING"


def read_zones(spark, cfg):
    """Catálogo de zonas con esquema explícito (sin inferSchema)."""
    path = os.path.join(cfg["_paths"]["raw"], "reference", "taxi_zone_lookup.csv")
    return spark.read.option("header", True).schema(ZONE_SCHEMA).csv(path)


# =============================================================================
# FASE 1 - EXTRACCIÓN E INVENTARIO
# =============================================================================
def phase1_extract(spark, cfg, ctx, logger, download=True):
    p = cfg["_paths"]
    if download:
        extract.download_tlc_files(cfg, logger)
        extract.download_zone_lookup(cfg, logger)
        extract.fetch_bad_parquet(cfg, logger)
    if cfg["sources"].get("generate_synthetic_bad_files"):
        extract.generate_synthetic_bad_files(cfg, logger)
    rows = extract.build_inventory(spark, cfg, ctx["process_id"], logger)
    inv = extract.inventory_dataframe(spark, rows)
    inv.coalesce(1).write.mode("overwrite").parquet(os.path.join(p["audit"], "audit_file_inventory"))
    utils.save_json(rows, os.path.join(p["audit"], "audit_file_inventory.json"))
    summary = {r["read_status"]: 0 for r in rows}
    for r in rows:
        summary[r["read_status"]] += 1
    utils.mark_phase(cfg, ctx, "01_extraccion", "OK", files=len(rows), read_status=summary)
    return inv, rows


# =============================================================================
# FASE 2/3 - DIAGNÓSTICO, RECONSTRUCCIÓN Y BRONZE
# =============================================================================
def phase2_bronze(spark, cfg, ctx, logger):
    from pyspark.sql import functions as F
    p = cfg["_paths"]
    rows = utils.load_json(os.path.join(p["audit"], "audit_file_inventory.json"))
    diags, bronze_path = schema_recovery.diagnose_and_build_bronze(spark, cfg, ctx, rows, logger)
    ddf = schema_recovery.diagnostics_dataframe(spark, diags)
    ddf.coalesce(1).write.mode("overwrite").parquet(os.path.join(p["audit"], "schema_diagnostics"))
    utils.save_json(diags, os.path.join(p["audit"], "schema_diagnostics.json"))
    # Inventario final = inventario de lectura + categoría y disposición de cada archivo
    inv = spark.read.parquet(os.path.join(p["audit"], "audit_file_inventory"))
    enriched = inv.join(ddf.select("relative_path", F.col("category").alias("recovery_category"), "disposition",
                                   "records_integrated", "records_lost"), "relative_path", "left")
    enriched.coalesce(1).write.mode("overwrite").parquet(os.path.join(p["audit"], "audit_file_inventory_final"))
    cats = {}
    for d in diags:
        cats[d["category"]] = cats.get(d["category"], 0) + 1
    utils.mark_phase(cfg, ctx, "02_diagnostico_reconstruccion", "OK", categories=cats,
                     bronze_records=sum(d["records_integrated"] or 0 for d in diags))
    return ddf, bronze_path


# =============================================================================
# FASE 4/5/6 - TRANSFORMACIÓN, CALIDAD Y GOLD
# =============================================================================
def phase3_silver_gold(spark, cfg, ctx, logger, profile=True):
    """profile=False omite el perfilado de bronze (solo es evidencia; no cambia silver ni gold).
    Lo usa la prueba de idempotencia del notebook 05 para no repetir una lectura completa."""
    from pyspark.sql import functions as F
    p = cfg["_paths"]
    pid = ctx["process_id"]
    bronze = spark.read.parquet(os.path.join(p["bronze"], "trips"))
    zones = utils.small_cache(read_zones(spark, cfg), cfg)
    # Perfilado (evidencia de problemas antes de decidir)
    if profile:
        prof = quality_rules.profile_bronze(quality_rules.add_zone_flags(bronze, zones))
        prof.coalesce(1).write.mode("overwrite").parquet(os.path.join(p["audit"], "bronze_profile"))
    # Reglas
    doc, rules = quality_rules.load_rules(cfg)
    rules_df = quality_rules.rules_dataframe(spark, rules)
    rules_df.coalesce(1).write.mode("overwrite").parquet(os.path.join(p["audit"], "etl_rule_catalog"))
    prepared, thresholds = transformations.prepare_for_rules(bronze, zones, cfg)
    # Se calcula una vez y se reutiliza (persist en clúster clásico; Parquet intermedio en serverless)
    evaluated = utils.materialize(spark, quality_rules.evaluate_rules(prepared, rules), cfg, "evaluated")
    # Silver válido
    silver_path = os.path.join(p["silver"], "trips")
    (evaluated.filter("quality_status <> 'REJECTED'").select(*transformations.SILVER_COLUMNS)
        .repartition("service_type", "year", "month")
        .write.mode("overwrite").option("maxRecordsPerFile", cfg["spark"]["max_records_per_file"])
        .partitionBy("service_type", "year", "month").parquet(silver_path))
    # Rechazados (registros + archivos)
    rej = quality_rules.rejected_records(evaluated, rules_df, pid)
    diag = spark.read.parquet(os.path.join(p["audit"], "schema_diagnostics"))
    rej_all = rej.unionByName(quality_rules.file_level_rejections(spark, diag, pid))
    (rej_all.repartition("service_type").write.mode("overwrite").partitionBy("service_type")
        .parquet(os.path.join(p["quarantine"], "quality_rejected_records")))
    # Métricas
    metrics = quality_rules.metrics_summary(evaluated, pid)
    metrics.coalesce(1).write.mode("overwrite").parquet(os.path.join(p["audit"], "quality_metrics_summary"))
    hits = quality_rules.rule_hit_summary(evaluated)
    hits.coalesce(1).write.mode("overwrite").parquet(os.path.join(p["audit"], "rule_hit_summary"))
    thresholds.coalesce(1).write.mode("overwrite").parquet(os.path.join(p["audit"], "outlier_thresholds"))
    # Gold
    silver_valid = spark.read.parquet(silver_path)
    rej_rec = spark.read.parquet(os.path.join(p["quarantine"], "quality_rejected_records"))
    trips, daily, loc = transformations.build_gold(spark, silver_valid, rej_rec, zones, pid)
    # Sin repartition: cada archivo de silver ya pertenece a UNA sola partición, así que cada tarea escribe
    # en una sola carpeta (mismo número de archivos que silver) y se evita un shuffle de todos los viajes.
    (trips.write.mode("overwrite")
        .option("maxRecordsPerFile", cfg["spark"]["max_records_per_file"])
        .partitionBy("service_type", "year", "month").parquet(os.path.join(p["gold"], "gold_trips_clean")))
    daily.coalesce(1).write.mode("overwrite").parquet(os.path.join(p["gold"], "gold_daily_revenue"))
    loc.coalesce(1).write.mode("overwrite").parquet(os.path.join(p["gold"], "gold_location_performance"))
    # Conciliación (las claves rechazadas se calculan aquí, mientras evaluated está en caché)
    rej_keys = evaluated.filter("quality_status = 'REJECTED'").select("service_type", "source_file", "trip_id").distinct().count()
    rec = reconcile(spark, cfg, rejected_keys_evaluated=rej_keys)
    utils.release(evaluated, cfg, "evaluated")
    utils.mark_phase(cfg, ctx, "03_transformacion_validacion", "OK" if rec["ok"] else "CON_OBSERVACIONES", reconciliation=rec)
    return rec


def reconcile(spark, cfg, rejected_keys_evaluated=None):
    """Pruebas de conciliación entre capas. Devuelve dict y lo guarda en audit/."""
    from pyspark.sql import functions as F
    p = cfg["_paths"]
    bronze_n = spark.read.parquet(os.path.join(p["bronze"], "trips")).count()
    m = spark.read.parquet(os.path.join(p["audit"], "quality_metrics_summary")).agg(
        F.sum("total_records").alias("t"), F.sum("valid_records").alias("v"), F.sum("rejected_records").alias("r")).collect()[0]
    silver_n = spark.read.parquet(os.path.join(p["silver"], "trips")).count()
    rej = spark.read.parquet(os.path.join(p["quarantine"], "quality_rejected_records"))
    rej_distinct = rej.filter("trip_id IS NOT NULL").select("service_type", "source_file", "trip_id").distinct().count()
    g = spark.read.parquet(os.path.join(p["gold"], "gold_trips_clean"))
    gold_n = g.count()
    gold_dupes = gold_n - g.select("trip_id").distinct().count()
    rev_trips = g.agg(F.sum("total_amount")).collect()[0][0]
    rev_daily = spark.read.parquet(os.path.join(p["gold"], "gold_daily_revenue")).agg(F.sum("total_revenue")).collect()[0][0]
    rev_loc = spark.read.parquet(os.path.join(p["gold"], "gold_location_performance")).agg(F.sum("total_revenue")).collect()[0][0]
    checks = {
        "bronze_igual_total_metricas": bronze_n == m["t"],
        "total_igual_validos_mas_rechazados": m["t"] == m["v"] + m["r"],
        "silver_igual_validos": silver_n == m["v"],
        "todo_rechazado_tiene_evidencia": rejected_keys_evaluated is None or rej_distinct == rejected_keys_evaluated,
        "gold_igual_silver": gold_n == silver_n,
        "gold_sin_trip_id_duplicado": gold_dupes == 0,
        "ingreso_diario_concilia": rev_trips == rev_daily,
        "ingreso_por_zona_concilia": rev_trips == rev_loc}
    rec = {"bronze_records": bronze_n, "total_records": int(m["t"]), "valid_records": int(m["v"]),
           "rejected_records": int(m["r"]), "silver_records": silver_n, "rejected_distinct_trips": rej_distinct,
           "gold_records": gold_n, "revenue_trips_clean": str(rev_trips), "revenue_daily": str(rev_daily),
           "revenue_location": str(rev_loc), "checks": checks, "ok": all(checks.values())}
    utils.save_json(rec, os.path.join(p["audit"], "reconciliation.json"))
    return rec


def fingerprints(spark, cfg):
    """Huellas de contenido de las salidas (idempotencia)."""
    p = cfg["_paths"]
    out = {}
    for name, path in [("silver_trips", os.path.join(p["silver"], "trips")),
                       ("quality_rejected_records", os.path.join(p["quarantine"], "quality_rejected_records")),
                       ("quality_metrics_summary", os.path.join(p["audit"], "quality_metrics_summary")),
                       ("gold_trips_clean", os.path.join(p["gold"], "gold_trips_clean")),
                       ("gold_daily_revenue", os.path.join(p["gold"], "gold_daily_revenue")),
                       ("gold_location_performance", os.path.join(p["gold"], "gold_location_performance"))]:
        out[name] = transformations.content_fingerprint(spark.read.parquet(path))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config/etl_config.yaml")
    ap.add_argument("--phases", nargs="+", type=int, default=[1, 2, 3])
    ap.add_argument("--no-download", action="store_true")
    a = ap.parse_args()
    cfg = utils.load_config(a.config)
    spark = utils.get_spark(cfg)
    utils.prepare_storage(spark, cfg)
    utils.ensure_layout(cfg)
    ctx = utils.start_process(cfg) if 1 in a.phases else utils.load_process(cfg)
    logger = utils.get_logger(cfg, ctx["process_id"])
    logger.info(f"process_id = {ctx['process_id']}")
    try:
        if 1 in a.phases:
            phase1_extract(spark, cfg, ctx, logger, download=not a.no_download)
        if 2 in a.phases:
            phase2_bronze(spark, cfg, ctx, logger)
        if 3 in a.phases:
            rec = phase3_silver_gold(spark, cfg, ctx, logger)
            logger.info(json.dumps(rec["checks"], ensure_ascii=False))
            fp = fingerprints(spark, cfg)
            utils.save_json(fp, os.path.join(cfg["_paths"]["audit"], f"fingerprints_{ctx['process_id']}.json"))
            logger.info(json.dumps(fp))
    finally:
        utils.save_logs(cfg)                                  # los logs locales quedan en audit/logs del Volume


if __name__ == "__main__":
    main()
