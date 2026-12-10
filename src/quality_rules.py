"""
quality_rules.py - Fase 5: Calidad de datos.

- Perfilado de bronze: MUESTRA los problemas (conteos + filas de ejemplo) sin corregir nada.
- Motor de reglas declarativo: lee metadata/business_rules.json y evalúa todas las reglas en
  una sola pasada sobre los datos.
- quality_rejected_records: una fila por (registro, regla crítica incumplida) con valor original.
- quality_metrics_summary: métricas por servicio, año y mes.
- Conciliación: registros bronze = válidos + rechazados.
"""
import os
import json

from .utils import load_json

# =============================================================================
# 1. PERFILADO DE BRONZE (diagnóstico, no decisión)
# Cada problema tiene una condición SQL y las columnas que se muestran como evidencia.
# =============================================================================
PROFILE_PROBLEMS = {
    "P01_pickup_o_dropoff_nulo": ("pickup_datetime IS NULL OR dropoff_datetime IS NULL",
                                  ["pickup_datetime", "dropoff_datetime"]),
    "P02_zona_nula": ("pickup_location_id IS NULL OR dropoff_location_id IS NULL",
                      ["pickup_location_id", "dropoff_location_id"]),
    "P03_tarifa_o_total_nulo": ("fare_amount IS NULL OR total_amount IS NULL", ["fare_amount", "total_amount"]),
    "P04_distancia_nula": ("trip_distance IS NULL", ["trip_distance"]),
    "P05_error_de_tipo": ("size(_cast_errors) > 0", ["_cast_errors"]),
    "P06_recogida_despues_de_llegada": ("pickup_datetime > dropoff_datetime", ["pickup_datetime", "dropoff_datetime"]),
    "P07_fecha_futura": ("pickup_datetime > current_timestamp()", ["pickup_datetime"]),
    "P08_fecha_fuera_de_particion": ("to_date(pickup_datetime) < date_sub(make_date(year, month, 1), 1) OR to_date(pickup_datetime) >= add_months(make_date(year, month, 1), 1)",
                                     ["pickup_datetime", "year", "month"]),
    "P09_distancia_cero_o_negativa": ("trip_distance <= 0", ["trip_distance", "fare_amount", "total_amount"]),
    "P10_duracion_cero": ("pickup_datetime = dropoff_datetime", ["pickup_datetime", "dropoff_datetime"]),
    "P11_monto_negativo": ("fare_amount < 0 OR total_amount < 0 OR tip_amount < 0 OR tolls_amount < 0 OR extra_amount < 0 OR mta_tax < 0",
                           ["fare_amount", "tip_amount", "tolls_amount", "total_amount", "payment_type"]),
    "P12_total_cero": ("total_amount = 0", ["fare_amount", "total_amount", "payment_type"]),
    "P13_zona_inexistente_en_catalogo": ("(pickup_location_id IS NOT NULL AND NOT _pu_zone_exists) OR (dropoff_location_id IS NOT NULL AND NOT _do_zone_exists)",
                                         ["pickup_location_id", "dropoff_location_id"]),
    "P14_pasajeros_nulos_o_cero": ("service_type <> 'fhvhv' AND (passenger_count IS NULL OR passenger_count = 0)", ["passenger_count", "payment_type"]),
    "P15_tipo_pago_fuera_de_dominio": ("service_type <> 'fhvhv' AND (payment_type IS NULL OR payment_type NOT IN (1,2,3,4,5,6))", ["payment_type"]),
}
BASE_COLS = ["service_type", "source_file"]


def add_zone_flags(df, zones_df):
    """Integridad referencial: marca si PU/DO existen en el catálogo de zonas.
    broadcast: el catálogo tiene ~265 filas, se envía completo a cada tarea (sin shuffle)."""
    from pyspark.sql import functions as F
    z = zones_df.select(F.col("LocationID").cast("int").alias("_zid")).distinct()
    out = (df.join(F.broadcast(z.withColumnRenamed("_zid", "_pu_zid")), df.pickup_location_id == F.col("_pu_zid"), "left")
             .join(F.broadcast(z.withColumnRenamed("_zid", "_do_zid")), df.dropoff_location_id == F.col("_do_zid"), "left")
             .withColumn("_pu_zone_exists", F.col("_pu_zid").isNotNull())
             .withColumn("_do_zone_exists", F.col("_do_zid").isNotNull())
             .drop("_pu_zid", "_do_zid"))
    return out


def profile_bronze(df):
    """Una sola pasada: cuenta cada problema por servicio. Devuelve formato largo
    (service_type, problema, registros_afectados, total_registros, porcentaje)."""
    from pyspark.sql import functions as F
    aggs = [F.count(F.lit(1)).alias("total_registros")]
    for key, (cond, _) in PROFILE_PROBLEMS.items():
        aggs.append(F.sum(F.when(F.coalesce(F.expr(cond), F.lit(False)), 1).otherwise(0)).alias(key))
    aggs.append((F.count(F.lit(1)) - F.countDistinct("_profile_key")).alias("P16_duplicados_exactos"))
    keyed = df.withColumn("_profile_key", F.xxhash64("service_type", "vendor_id", "pickup_datetime", "dropoff_datetime",
                                                       "pickup_location_id", "dropoff_location_id", "trip_distance",
                                                       "fare_amount", "tip_amount", "total_amount"))
    wide = keyed.groupBy("service_type").agg(*aggs)
    keys = list(PROFILE_PROBLEMS) + ["P16_duplicados_exactos"]
    stack = "stack({n}, {pairs}) as (problema, registros_afectados)".format(
        n=len(keys), pairs=", ".join(f"'{k}', cast({k} as bigint)" for k in keys))
    long = wide.select("service_type", "total_registros", F.expr(stack))
    return (long.withColumn("porcentaje", F.round(F.col("registros_afectados") / F.col("total_registros") * 100, 4))
                .orderBy("problema", "service_type"))


def problem_rows(df):
    """OPTIMIZACIÓN: filas que tienen AL MENOS un problema del perfilado (unos pocos % del total).
    Se materializa una sola vez (utils.materialize) y de ahí salen todas las muestras de evidencia: una lectura de bronze
    en lugar de una por problema (16 lecturas de ~45 millones de filas)."""
    from pyspark.sql import functions as F
    any_problem = " OR ".join(f"coalesce(({cond}), false)" for cond, _ in PROFILE_PROBLEMS.values())
    return df.filter(F.expr(any_problem))


def problem_samples(df, problem, n=5):
    """Filas de ejemplo de un problema: la evidencia que se debe VER en el notebook."""
    from pyspark.sql import functions as F
    cond, cols = PROFILE_PROBLEMS[problem]
    return df.filter(F.coalesce(F.expr(cond), F.lit(False))).select(*BASE_COLS, *cols).limit(n)


def duplicate_samples(df, n=5):
    """Ejemplos de viajes idénticos repetidos (mismo contenido de negocio)."""
    from pyspark.sql import functions as F, Window
    k = F.xxhash64("service_type", "vendor_id", "pickup_datetime", "dropoff_datetime", "pickup_location_id",
                   "dropoff_location_id", "trip_distance", "fare_amount", "tip_amount", "total_amount")
    w = Window.partitionBy("_k")
    d = df.withColumn("_k", k).withColumn("_n", F.count(F.lit(1)).over(w)).filter("_n > 1")
    return d.select("_k", "_n", *BASE_COLS, "pickup_datetime", "pickup_location_id", "dropoff_location_id",
                    "trip_distance", "total_amount").orderBy("_k", "source_file").limit(n)


# =============================================================================
# 2. MOTOR DE REGLAS
# =============================================================================
def load_rules(cfg):
    """Lee business_rules.json y reemplaza {parametros} con los umbrales de la configuración."""
    doc = load_json(os.path.join(cfg["_paths"]["metadata"], "business_rules.json"))
    params = {k: (", ".join(str(x) for x in v) if isinstance(v, list) else v) for k, v in cfg["quality"].items()}
    rules = []
    for r in doc["record_rules"]:
        r = dict(r)
        for field in ("fail_condition", "technical_reason", "business_reason", "justification", "original_value_expr"):
            if r.get(field):
                r[field] = r[field].format(**params)
        rules.append(r)
    return doc, rules


def rules_dataframe(spark, rules):
    """Catálogo de reglas como DataFrame (se muestra en el notebook y se une a los rechazados)."""
    rows = [(r["rule_id"], r["name"], r["dimension"], r["severity"], r["action"], ",".join(r["applies_to"]),
             ",".join(r["columns"]), r["fail_condition"], r["technical_reason"], r["business_reason"],
             r["justification"], bool(r["marks_suspicious"]), r.get("case_requirement")) for r in rules]
    cols = ["rule_id", "name", "dimension", "severity", "action", "applies_to", "columns", "fail_condition",
            "technical_reason", "business_reason", "justification", "marks_suspicious", "case_requirement"]
    return spark.createDataFrame(rows, cols)


def _value_expr(rule):
    """Texto con el valor original que provocó el fallo (evidencia para quality_rejected_records)."""
    from pyspark.sql import functions as F
    if rule.get("original_value_expr"):
        return F.expr(rule["original_value_expr"])
    parts = [F.concat(F.lit(f"{c}="), F.coalesce(F.col(c).cast("string"), F.lit("NULL"))) for c in rule["columns"]]
    return F.concat_ws("; ", *parts)


def evaluate_rules(df, rules):
    """Evalúa TODAS las reglas en una sola proyección. Agrega:
    rule_failures (array de structs), quality_status, is_suspicious_trip."""
    from pyspark.sql import functions as F
    checks = []
    for r in rules:
        applies = F.col("service_type").isin(r["applies_to"])
        fails = F.coalesce(F.expr(r["fail_condition"]), F.lit(False)) & applies   # NULL en la condición = no falla
        checks.append(F.when(fails, F.struct(F.lit(r["rule_id"]).alias("rule_id"),
                                             F.lit(r["severity"]).alias("severity"),
                                             F.lit(",".join(r["columns"])).alias("rejection_column"),
                                             _value_expr(r).cast("string").alias("original_value"),
                                             F.lit(bool(r["marks_suspicious"])).alias("marks_suspicious"))))
    failures = F.filter(F.array(*checks), lambda x: x.isNotNull())
    out = df.withColumn("rule_failures", failures)
    has_crit = F.exists("rule_failures", lambda x: x["severity"] == "CRITICA")
    has_warn = F.size("rule_failures") > 0
    out = (out.withColumn("quality_status", F.when(has_crit, "REJECTED").when(has_warn, "VALID_WITH_WARNINGS").otherwise("VALID"))
              .withColumn("is_suspicious_trip", F.exists("rule_failures", lambda x: x["marks_suspicious"]))
              .withColumn("failed_rule_ids", F.transform("rule_failures", lambda x: x["rule_id"])))
    return out


# =============================================================================
# 3. TABLAS DE CALIDAD
# =============================================================================
STAGE_BY_RULE = {"R05": "BRONZE_TYPE_CASTING", "R15": "SILVER_DEDUPLICATION"}


def rejected_records(evaluated, rules_df, process_id):
    """Una fila por cada regla CRÍTICA incumplida por cada registro rechazado."""
    from pyspark.sql import functions as F
    # CASE en lugar de un mapa: con ANSI activo, buscar en un mapa una clave que no existe es un error
    stage = F.lit("SILVER_QUALITY_RULES")
    for k, v in STAGE_BY_RULE.items():
        stage = F.when(F.col("f.rule_id") == k, F.lit(v)).otherwise(stage)
    exploded = (evaluated.filter("quality_status = 'REJECTED'")
                .select("trip_id", "service_type", "source_file", "year", "month", "pickup_datetime",
                        F.explode("rule_failures").alias("f"))
                .filter("f.severity = 'CRITICA'"))
    reasons = rules_df.select("rule_id", "name", "technical_reason", "business_reason")
    return (exploded.join(F.broadcast(reasons), exploded["f.rule_id"] == reasons.rule_id, "left")
            .select(F.lit(process_id).alias("process_id"), "trip_id", "service_type", "source_file",
                    stage.alias("rejection_stage"),
                    F.concat(F.col("f.rule_id"), F.lit(" - "), F.col("name")).alias("rejection_rule"),
                    F.col("f.rejection_column").alias("rejection_column"),
                    F.col("f.original_value").alias("original_value"),
                    "technical_reason", "business_reason",
                    F.current_timestamp().alias("rejected_at"),
                    "year", "month", F.to_date("pickup_datetime").alias("trip_date")))


def file_level_rejections(spark, diagnostics_df, process_id):
    """Archivos en cuarentena como filas de quality_rejected_records (trip_id = NULL)."""
    from pyspark.sql import functions as F
    q = diagnostics_df.filter("disposition = 'QUARANTINED' OR records_lost > 0")
    return q.select(F.lit(process_id).alias("process_id"), F.lit(None).cast("string").alias("trip_id"),
                    "service_type", F.col("relative_path").alias("source_file"),
                    F.lit("EXTRACTION_FILE_DIAGNOSIS").alias("rejection_stage"),
                    F.col("category").alias("rejection_rule"),
                    F.lit("<archivo completo>").alias("rejection_column"),
                    F.concat(F.lit("registros_perdidos="), F.coalesce(F.col("records_lost").cast("string"), F.lit("?"))).alias("original_value"),
                    F.coalesce("error_message", "issues").alias("technical_reason"),
                    F.col("recommended_action").alias("business_reason"),
                    F.current_timestamp().alias("rejected_at"),
                    F.lit(None).cast("int").alias("year"), F.lit(None).cast("int").alias("month"),
                    F.lit(None).cast("date").alias("trip_date"))


def metrics_summary(evaluated, process_id):
    """quality_metrics_summary por servicio, año y mes (de la partición de origen)."""
    from pyspark.sql import functions as F
    null_rules = ["R01", "R02", "R03", "R04"]
    is_null_crit = F.exists("failed_rule_ids", lambda x: x.isin(null_rules))
    g = (evaluated.groupBy("service_type", "year", "month")
         .agg(F.count(F.lit(1)).alias("total_records"),
              F.sum(F.when(F.col("quality_status") != "REJECTED", 1).otherwise(0)).alias("valid_records"),
              F.sum(F.when(F.col("quality_status") == "REJECTED", 1).otherwise(0)).alias("rejected_records"),
              F.sum(F.when(F.array_contains("failed_rule_ids", "R15"), 1).otherwise(0)).alias("duplicate_records"),
              F.sum(F.when(is_null_crit, 1).otherwise(0)).alias("null_critical_records"),
              F.sum(F.when(F.col("is_suspicious_trip"), 1).otherwise(0)).alias("suspicious_records"),
              F.sum(F.when(F.col("quality_status") == "VALID_WITH_WARNINGS", 1).otherwise(0)).alias("warning_records")))
    return (g.withColumn("quality_percentage", F.round(F.col("valid_records") / F.col("total_records") * 100, 2).cast("decimal(5,2)"))
             .withColumn("process_id", F.lit(process_id))
             .withColumn("processed_at", F.current_timestamp())
             .select("process_id", "service_type", "year", "month", "total_records", "valid_records", "rejected_records",
                     "duplicate_records", "null_critical_records", "suspicious_records", "quality_percentage",
                     "processed_at", "warning_records"))


def rule_hit_summary(evaluated):
    """Cuántos registros incumple cada regla, por servicio (para el informe)."""
    from pyspark.sql import functions as F
    return (evaluated.select("service_type", F.explode("failed_rule_ids").alias("rule_id"))
            .groupBy("rule_id", "service_type").count().orderBy("rule_id", "service_type"))
