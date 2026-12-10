"""
transformations.py - Fases 4 y 6: Transformación y enriquecimiento analítico.

- Campos derivados: duración, velocidad, tarifa por milla, % propina, viaje a aeropuerto.
- trip_id determinístico (SHA-256) y marca de duplicados técnicos / operacionales.
- Umbrales de outliers por servicio (percentil aproximado).
- Construcción de las tablas gold.
"""
from .quality_rules import add_zone_flags


# =============================================================================
# 1. CAMPOS DERIVADOS
# =============================================================================
def add_derived_fields(df, cfg):
    """Métricas derivadas exigidas por el caso. Las divisiones por cero devuelven NULL (no infinito)."""
    from pyspark.sql import functions as F
    q = cfg["quality"]
    dur = (F.col("dropoff_datetime").cast("long") - F.col("pickup_datetime").cast("long")) / 60.0
    out = (df.withColumn("trip_duration_minutes", F.round(dur, 2))
             .withColumn("average_speed_mph", F.when(F.col("trip_duration_minutes") > 0,
                                                     F.round(F.col("trip_distance") / (F.col("trip_duration_minutes") / 60.0), 2)))
             .withColumn("fare_per_mile", F.when(F.col("trip_distance") > 0,
                                                 F.round(F.col("fare_amount").cast("double") / F.col("trip_distance"), 2)))
             .withColumn("tip_percentage", F.when(F.col("fare_amount") > 0,
                                                  F.round(F.col("tip_amount").cast("double") / F.col("fare_amount").cast("double") * 100, 2)))
             .withColumn("is_airport_trip", F.col("pickup_location_id").isin(q["airport_location_ids"])
                         | F.col("dropoff_location_id").isin(q["airport_location_ids"])
                         | (F.coalesce(F.col("airport_fee"), F.lit(0)) > 0)
                         | F.col("ratecode_id").isin(2, 3))
             .withColumn("is_airport_trip", F.coalesce("is_airport_trip", F.lit(False)))
             .withColumn("trip_date", F.to_date("pickup_datetime"))
             .withColumn("processing_date", F.current_date()))
    return out


# =============================================================================
# 2. IDENTIDAD Y DUPLICADOS
# =============================================================================
TRIP_ID_COLUMNS = ["service_type", "vendor_id", "pickup_datetime", "dropoff_datetime", "pickup_location_id",
                   "dropoff_location_id", "trip_distance", "fare_amount", "tip_amount", "total_amount"]


def add_trip_id(df):
    """trip_id = SHA-256 de los atributos de negocio. No incluye source_file ni fechas de carga:
    el mismo viaje en dos archivos produce el mismo id (así se detectan duplicados entre archivos)."""
    from pyspark.sql import functions as F
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("∅")) for c in TRIP_ID_COLUMNS]
    return df.withColumn("trip_id", F.sha2(F.concat_ws("|", *parts), 256))


# Columnas que no forman parte del trip_id pero desempatan dos registros con el mismo trip_id
# dentro del mismo archivo. Sin este desempate row_number() elegiría uno al azar y dos corridas
# podrían conservar registros distintos (rompería la idempotencia).
TIE_BREAK_COLUMNS = ["passenger_count", "ratecode_id", "payment_type", "extra_amount", "mta_tax", "tolls_amount",
                     "improvement_surcharge", "congestion_surcharge", "airport_fee", "sales_tax", "black_car_fund"]


def flag_duplicates(df):
    """Duplicado técnico: mismo trip_id; se conserva el de menor (source_priority, source_file).
    Duplicado operacional: mismo vendor, hora de recogida, origen y destino con trip_id distinto.
    Viaje revertido: positivo cuyo espejo negativo (mismo grupo operacional) existe."""
    from pyspark.sql import functions as F, Window
    tie = F.xxhash64(*[F.col(c) for c in TIE_BREAK_COLUMNS if c in df.columns])
    w_tech = Window.partitionBy("trip_id").orderBy("source_priority", "source_file", tie)
    w_op = Window.partitionBy("service_type", "vendor_id", "pickup_datetime", "pickup_location_id", "dropoff_location_id")
    return (df.withColumn("_dup_rank", F.row_number().over(w_tech))
              .withColumn("_is_technical_duplicate", F.col("_dup_rank") > 1)
              .withColumn("_is_operational_duplicate",
                          F.col("pickup_datetime").isNotNull() & (F.min("trip_id").over(w_op) != F.max("trip_id").over(w_op)))
              # Viaje revertido: en el mismo grupo existe un registro con el total en negativo (anulación/disputa)
              .withColumn("_is_reversed",
                          F.coalesce((F.col("total_amount") > 0) & (F.min("total_amount").over(w_op) == -F.col("total_amount")), F.lit(False)))
              .drop("_dup_rank"))


# =============================================================================
# 3. OUTLIERS
# =============================================================================
def outlier_thresholds(df, cfg):
    """Percentil (config: quality.outlier_quantile) de distancia y tarifa por milla por servicio.
    Se calcula solo sobre valores positivos (3 filas: una por servicio)."""
    from pyspark.sql import functions as F
    qv = float(cfg["quality"]["outlier_quantile"])
    return (df.filter("trip_distance > 0 AND fare_per_mile > 0")
              .select("service_type", "trip_distance", "fare_per_mile")      # lectura selectiva: solo 3 columnas
              .groupBy("service_type")
              .agg(F.percentile_approx("trip_distance", qv, 10000).alias("_p_dist"),
                   F.percentile_approx("fare_per_mile", qv, 10000).alias("_p_fpm")))


def add_outlier_thresholds(df, cfg, th=None):
    """Une los umbrales con broadcast (3 filas, sin shuffle de los viajes)."""
    from pyspark.sql import functions as F
    th = outlier_thresholds(df, cfg) if th is None else th
    return df.join(F.broadcast(th), "service_type", "left"), th


# =============================================================================
# 4. PREPARACIÓN COMPLETA DE SILVER
# =============================================================================
def prepare_for_rules(bronze_df, zones_df, cfg):
    """bronze -> columnas que necesitan las reglas (derivados, zonas, trip_id, duplicados, outliers)."""
    df = add_derived_fields(bronze_df, cfg)
    # OPTIMIZACIÓN: los percentiles se calculan ANTES de las ventanas de duplicados. Así su subconsulta
    # solo lee bronze (3 columnas) y no repite los dos shuffles de flag_duplicates.
    th = outlier_thresholds(df, cfg)
    df = add_zone_flags(df, zones_df)
    df = add_trip_id(df)
    df = flag_duplicates(df)
    df, thresholds = add_outlier_thresholds(df, cfg, th)
    return df, thresholds


SILVER_COLUMNS = ["trip_id", "service_type", "vendor_id", "pickup_datetime", "dropoff_datetime", "passenger_count",
                  "trip_distance", "pickup_location_id", "dropoff_location_id", "ratecode_id", "payment_type",
                  "fare_amount", "extra_amount", "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge",
                  "congestion_surcharge", "airport_fee", "sales_tax", "black_car_fund", "total_amount",
                  "trip_duration_minutes", "average_speed_mph", "fare_per_mile", "tip_percentage", "is_airport_trip",
                  "is_suspicious_trip", "trip_date", "processing_date", "year", "month", "source_file",
                  "source_priority", "ingestion_timestamp", "process_id", "quality_status", "failed_rule_ids"]


# =============================================================================
# 5. GOLD
# =============================================================================
GOLD_TRIPS_COLUMNS = ["trip_id", "service_type", "pickup_datetime", "dropoff_datetime", "trip_duration_minutes",
                      "trip_distance", "pickup_location_id", "dropoff_location_id", "payment_type", "fare_amount",
                      "tip_amount", "total_amount", "tip_percentage", "average_speed_mph", "year", "month", "source_file",
                      # enriquecimiento
                      "fare_per_mile", "is_airport_trip", "is_suspicious_trip", "quality_status", "trip_date", "process_id"]


def build_gold(spark, silver_valid, rejected_rec_df, zones_df, process_id):
    """Construye las tres tablas gold desde silver (solo registros válidos)."""
    from pyspark.sql import functions as F
    trips = silver_valid.select(*GOLD_TRIPS_COLUMNS)

    # --- gold_daily_revenue ---
    daily = (trips.groupBy("service_type", "trip_date")
             .agg(F.count(F.lit(1)).alias("total_trips"),
                  F.sum("total_amount").cast("decimal(18,2)").alias("total_revenue"),
                  F.round(F.avg("fare_amount"), 2).cast("decimal(12,2)").alias("average_fare"),
                  F.round(F.avg("tip_amount"), 2).cast("decimal(12,2)").alias("average_tip"),
                  F.round(F.avg("trip_distance"), 2).alias("average_trip_distance"),
                  F.round(F.avg("trip_duration_minutes"), 2).alias("average_trip_duration")))
    # Registros rechazados por día de recogida (un registro cuenta una vez aunque falle varias reglas)
    rej_day = (rejected_rec_df.filter(F.col("trip_id").isNotNull() & F.col("trip_date").isNotNull())
               .select("service_type", "trip_date", "trip_id").distinct()
               .groupBy("service_type", "trip_date").agg(F.count(F.lit(1)).alias("rejected_records")))
    daily = (daily.join(rej_day, ["service_type", "trip_date"], "left")
                  .withColumn("rejected_records", F.coalesce("rejected_records", F.lit(0)).cast("long"))
                  .withColumn("quality_percentage",
                              F.round(F.col("total_trips") / (F.col("total_trips") + F.col("rejected_records")) * 100, 2).cast("decimal(5,2)"))
                  .withColumn("process_id", F.lit(process_id))
                  .orderBy("service_type", "trip_date"))

    # --- gold_location_performance (enriquecida con nombres de zona) ---
    z = zones_df.select(F.col("LocationID").cast("int").alias("id"), F.col("Borough").alias("borough"), F.col("Zone").alias("zone"))
    loc = (trips.groupBy("service_type", "pickup_location_id", "dropoff_location_id")
           .agg(F.count(F.lit(1)).alias("total_trips"),
                F.sum("total_amount").cast("decimal(18,2)").alias("total_revenue"),
                F.round(F.avg("fare_amount"), 2).cast("decimal(12,2)").alias("average_fare"),
                F.round(F.avg("trip_distance"), 2).alias("average_distance"),
                F.round(F.avg("trip_duration_minutes"), 2).alias("average_duration"),
                F.sum(F.when(F.col("is_suspicious_trip"), 1).otherwise(0)).alias("suspicious_trip_count")))
    loc = (loc.join(F.broadcast(z.select(F.col("id").alias("pickup_location_id"), F.col("borough").alias("pickup_borough"), F.col("zone").alias("pickup_zone"))), "pickup_location_id", "left")
              .join(F.broadcast(z.select(F.col("id").alias("dropoff_location_id"), F.col("borough").alias("dropoff_borough"), F.col("zone").alias("dropoff_zone"))), "dropoff_location_id", "left")
              .withColumn("process_id", F.lit(process_id))
              .select("service_type", "pickup_location_id", "dropoff_location_id", "total_trips", "total_revenue",
                      "average_fare", "average_distance", "average_duration", "suspicious_trip_count",
                      "pickup_borough", "pickup_zone", "dropoff_borough", "dropoff_zone", "process_id"))
    return trips, daily, loc


def content_fingerprint(df, exclude=("process_id", "ingestion_timestamp", "processed_at", "rejected_at", "processing_date")):
    """Huella del CONTENIDO de negocio (independiente del orden de filas):
    (número de filas, suma de xxhash64 de cada fila). Sirve para demostrar idempotencia."""
    from pyspark.sql import functions as F
    cols = [c for c in sorted(df.columns) if c not in exclude]
    r = df.select(F.count(F.lit(1)).alias("n"),
                  F.sum(F.xxhash64(*[F.col(c) for c in cols]).cast("decimal(38,0)")).alias("h")).collect()[0]
    return {"rows": int(r["n"]), "hash": str(r["h"])}
