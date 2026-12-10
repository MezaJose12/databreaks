"""
load.py - Fase 7: Carga en Delta Lake (Unity Catalog de Databricks).

Delta Lake es uno de los motores aceptados por el caso. Las tablas quedan consultables con
Databricks SQL (`catalogo.esquema.tabla`).

Estrategia idempotente (reejecutar NO duplica):
  - Cada tabla se escribe con mode("overwrite") en UNA transacción Delta: la versión nueva
    reemplaza a la anterior de forma atómica; si la escritura falla, la tabla queda como estaba.
  - Como todo el pipeline recalcula las tablas completas a partir de las capas, sobrescribir
    da exactamente el mismo contenido en cada corrida (no se acumulan filas).
  - gold_trips_clean se particiona por servicio/año/mes (partition pruning en las consultas).
  - Cada carga queda como una versión en DESCRIBE HISTORY (auditoría y viaje en el tiempo).
  - audit_process_runs es el único historial que se acumula: MERGE por (process_id, fase).
"""
import os
import re
import json

from .utils import utc_now


# =============================================================================
# 1. NOMBRES Y SCRIPTS SQL
# =============================================================================
def full_name(cfg, table):
    """catalogo.esquema.tabla con comillas invertidas."""
    d = cfg["database"]
    return f"`{d['catalog']}`.`{d['schema']}`.`{table}`"


def use_schema(spark, cfg):
    """Fija el catálogo y el esquema actuales: las consultas del caso se ejecutan con su texto exacto."""
    d = cfg["database"]
    spark.sql(f"USE CATALOG `{d['catalog']}`")
    spark.sql(f"USE SCHEMA `{d['schema']}`")


def sql_statements(cfg, path):
    """Lee un script .sql, reemplaza ${catalog}/${schema}/${volume} y lo divide por ';' al final de línea."""
    d = cfg["database"]
    with open(path, "r", encoding="utf-8") as f:
        text = f.read()
    for k in ("catalog", "schema", "volume"):
        text = text.replace("${" + k + "}", str(d[k]))
    text = "\n".join(l for l in text.splitlines() if not l.strip().startswith("--"))   # quita comentarios de línea
    return [s.strip() for s in re.split(r";\s*$", text, flags=re.MULTILINE) if s.strip()]


def run_sql_file(spark, cfg, path, ignore_errors=False):
    """Ejecuta un script sentencia por sentencia. Devuelve [(sentencia_corta, 'OK' | error)]."""
    out = []
    for stmt in sql_statements(cfg, path):
        short = " ".join(stmt.split())[:90]
        try:
            spark.sql(stmt)
            out.append((short, "OK"))
        except Exception as e:
            if not ignore_errors:
                raise
            out.append((short, str(e).splitlines()[0][:120]))
    return out


def setup_database(spark, cfg):
    """Esquema, Volume y tabla de historial (idempotente)."""
    return run_sql_file(spark, cfg, os.path.join(cfg["_paths"]["sql"], "01_create_schema.sql"))


def create_constraints(spark, cfg):
    """Restricciones CHECK (si ya existen, Databricks responde con error y se omite)."""
    return run_sql_file(spark, cfg, os.path.join(cfg["_paths"]["sql"], "02_constraints.sql"), ignore_errors=True)


def create_views(spark, cfg):
    """Vistas con formato $1,520.00 (CREATE OR REPLACE: idempotente)."""
    return run_sql_file(spark, cfg, os.path.join(cfg["_paths"]["sql"], "03_views.sql"))


# =============================================================================
# 2. CARGA IDEMPOTENTE
# =============================================================================
# Columnas de partición de cada tabla (None = tabla pequeña sin particionar)
LOAD_PLAN = {
    "audit_file_inventory":      None,
    "etl_rule_catalog":          None,
    "quality_rejected_records":  ["service_type"],
    "quality_metrics_summary":   None,
    "gold_trips_clean":          ["service_type", "year", "month"],
    "gold_daily_revenue":        None,
    "gold_location_performance": None,
}


def table_exists(spark, cfg, table):
    d = cfg["database"]
    return spark.catalog.tableExists(f"{d['catalog']}.{d['schema']}.{table}")


def load_table(spark, df, cfg, table, logger=None):
    """Sobrescribe la tabla Delta en una transacción. Devuelve filas antes/después y la versión creada."""
    name = full_name(cfg, table)
    t0 = utc_now()
    before = spark.table(name).count() if table_exists(spark, cfg, table) else 0
    w = df.write.format("delta").mode("overwrite")
    if cfg["database"].get("overwrite_schema"):
        w = w.option("overwriteSchema", "true")               # solo si cambió el esquema del código
    if LOAD_PLAN.get(table):
        w = w.partitionBy(*LOAD_PLAN[table])
    w.saveAsTable(name)
    after = spark.table(name).count()
    version = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").collect()[0]["version"]
    res = {"table": table, "rows_before": int(before), "rows_after": int(after), "delta_version": int(version),
           "partitioned_by": ",".join(LOAD_PLAN.get(table) or []) or "-",
           "seconds": round((utc_now() - t0).total_seconds(), 1)}
    if logger:
        logger.info(f"{table:<28} antes={before:>12,} después={after:>12,} versión={version} ({res['seconds']} s)")
    return res


def table_counts(spark, cfg, tables):
    """COUNT(*) de cada tabla (evidencia antes/después de reejecutar)."""
    return {t: int(spark.table(full_name(cfg, t)).count()) for t in tables}


def register_run(spark, cfg, process_id, phase, status, details):
    """Historial de ejecuciones en audit_process_runs (MERGE: una fila por proceso y fase)."""
    t = full_name(cfg, "audit_process_runs")
    spark.sql(f"""
        MERGE INTO {t} AS t
        USING (SELECT :pid AS process_id, :phase AS phase, :status AS status, :details AS details) AS s
        ON t.process_id = s.process_id AND t.phase = s.phase
        WHEN MATCHED THEN UPDATE SET status = s.status, finished_at = current_timestamp(), details = s.details
        WHEN NOT MATCHED THEN INSERT (process_id, phase, status, finished_at, details)
             VALUES (s.process_id, s.phase, s.status, current_timestamp(), s.details)""",
              args={"pid": process_id, "phase": phase, "status": status,
                    "details": json.dumps(details, default=str, ensure_ascii=False)})


def history(spark, cfg, table, n=5):
    """Últimas versiones Delta de una tabla (quién, cuándo, operación y filas escritas)."""
    return (spark.sql(f"DESCRIBE HISTORY {full_name(cfg, table)} LIMIT {int(n)}")
                 .select("version", "timestamp", "operation", "operationMetrics"))
