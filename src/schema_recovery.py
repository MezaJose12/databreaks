"""
schema_recovery.py - Fases 2 y 3: Diagnóstico de esquemas y reconstrucción.

1. Compara el esquema real de cada archivo contra expected_schema_<servicio>.json.
2. Detecta columnas faltantes, adicionales, con tipo distinto y equivalentes con otro nombre.
3. Clasifica cada archivo en una categoría de recuperación del caso.
4. Rescata row groups legibles de archivos parcialmente dañados.
5. Homologa yellow/green/fhvhv al esquema canónico (bronze) con conversión de tipos controlada.
"""
import os                    # rutas
import re                    # normalización de nombres
import json                  # esquemas en JSON
import shutil                # copia a cuarentena
import tempfile              # rescate armado en disco local

from .utils import load_json, utc_now, copy_file, try_conf

CRITICAL_SOURCE_CONCEPTS = ["pickup_datetime", "dropoff_datetime", "pickup_location_id",
                            "dropoff_location_id", "trip_distance", "fare_amount"]
TS_TYPES = ("timestamp", "timestamp_ntz")


# =============================================================================
# 1. CARGA DE CONTRATOS
# =============================================================================
def load_contracts(cfg):
    """Devuelve (esquemas esperados por servicio, esquema canónico)."""
    md = cfg["_paths"]["metadata"]
    expected = {s: load_json(os.path.join(md, f"expected_schema_{s}.json")) for s in ("yellow", "green", "fhvhv")}
    canonical = load_json(os.path.join(md, "canonical_schema_trips.json"))
    return expected, canonical


def norm(name):
    """Normaliza un nombre para compararlo: 'Airport_fee', 'airport_fee' y 'AIRPORT FEE' -> 'airportfee'."""
    return re.sub(r"[^a-z0-9]", "", name.lower())


def fields_from_schema_json(schema_json):
    """[(nombre, tipo_simple)] a partir del JSON de esquema de Spark."""
    from pyspark.sql.types import StructType
    st = StructType.fromJson(json.loads(schema_json))
    return [(f.name, f.dataType.simpleString()) for f in st.fields]


# =============================================================================
# 2. COMPARACIÓN CONTRA EL ESQUEMA ESPERADO
# =============================================================================
def compare_schema(actual_fields, expected, ts_as_long=False):
    """Compara columnas reales vs. contrato del servicio."""
    actual_by_norm = {norm(n): (n, t) for n, t in actual_fields}
    expected_norms = set()
    missing, type_mismatch, renamed = [], [], []
    for col in expected["columns"]:
        en = norm(col["name"])
        expected_norms.add(en)
        if en not in actual_by_norm:
            missing.append({"column": col["name"], "required": col["required"]})
            continue
        an, at = actual_by_norm[en]
        if an != col["name"]:                                   # mismo concepto, otra escritura
            renamed.append({"actual": an, "expected": col["name"]})
        accepted = col["accepted_types"]
        if at not in accepted:
            note = "timestamp INT64 en nanosegundos" if (ts_as_long and set(accepted) & set(TS_TYPES) and at == "bigint") else ""
            type_mismatch.append({"column": an, "actual_type": at, "expected_types": accepted, "note": note})
    extra = [n for n, _ in actual_fields if norm(n) not in expected_norms]
    return {"missing": missing, "extra": extra, "type_mismatch": type_mismatch, "renamed": renamed}


def resolve_mapping(actual_fields, service, canonical):
    """Para cada columna canónica, busca el nombre real en el archivo (sin distinguir mayúsculas
    ni guiones). Devuelve {canonica: nombre_real | None} y alias adicionales por similitud."""
    actual_by_norm = {norm(n): n for n, _ in actual_fields}
    mapping = {}
    for col in canonical["columns"]:
        if col["kind"] != "mapped":
            continue
        src = col["sources"].get(service)
        if src is None or isinstance(src, dict):                # concepto ausente o calculado
            mapping[col["name"]] = None
            continue
        found = None
        for alias in src:
            if norm(alias) in actual_by_norm:
                found = actual_by_norm[norm(alias)]
                break
        if found is None and norm(col["name"]) in actual_by_norm:   # p. ej. 'pu_location_id' ~ pickup_location_id
            found = actual_by_norm[norm(col["name"])]
        mapping[col["name"]] = found
    # Equivalencias por abreviatura conocida PU/DO (pu_location_id -> PULocationID)
    for canon, short in (("pickup_location_id", "pulocationid"), ("dropoff_location_id", "dolocationid")):
        if mapping.get(canon) is None:
            for n, _ in actual_fields:
                if norm(n).replace("_", "") == short:
                    mapping[canon] = n
    return mapping


def fhvhv_components(actual_fields):
    """Columnas FHVHV que componen el total (pueden faltar algunas)."""
    names = {norm(n): n for n, _ in actual_fields}
    return names


# =============================================================================
# 3. RESCATE DE ROW GROUPS (archivos parcialmente dañados)
# =============================================================================
def salvage_row_groups(path, out_path):
    """Lee cada row group por separado con pyarrow; guarda los legibles en un Parquet nuevo.
    pyarrow se usa solo para el rescate (Spark no permite leer un row group aislado)."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    result = {"row_groups_total": None, "row_groups_ok": 0, "row_groups_failed": [], "rows_recovered": 0,
              "rows_lost": 0, "recovered_path": None, "error": None}
    try:
        pf = pq.ParquetFile(path)
    except Exception as e:
        result["error"] = f"{type(e).__name__}: {e}"[:400]
        return result
    md = pf.metadata
    result["row_groups_total"] = md.num_row_groups
    tables = []
    for i in range(md.num_row_groups):
        try:
            t = pf.read_row_group(i)
            tables.append(t)
            result["row_groups_ok"] += 1
            result["rows_recovered"] += t.num_rows
        except Exception as e:
            result["row_groups_failed"].append({"row_group": i, "rows": md.row_group(i).num_rows, "error": str(e)[:200]})
            result["rows_lost"] += md.row_group(i).num_rows
    if tables:
        # microsegundos: Spark no lee timestamps en nanosegundos. Se escribe en local y se copia completo al Volume.
        tmp = os.path.join(tempfile.mkdtemp(prefix="salvage_"), "recovered.parquet")
        pq.write_table(pa.concat_tables(tables), tmp, coerce_timestamps="us", allow_truncated_timestamps=True)
        copy_file(tmp, out_path)
        shutil.rmtree(os.path.dirname(tmp), ignore_errors=True)
        result["recovered_path"] = out_path
    return result


# =============================================================================
# 4. CLASIFICACIÓN DEL ARCHIVO
# =============================================================================
RECOMMENDED_ACTION = {
    "VALID": "Integrar sin cambios.",
    "RECUPERABLE_SCHEMA_MISMATCH": "Integrar homologando nombres con la matriz canónica.",
    "RECUPERABLE_MISSING_COLUMNS": "Integrar agregando columnas faltantes con NULL controlado.",
    "RECUPERABLE_TYPE_CASTING": "Integrar convirtiendo tipos; los valores no convertibles se rechazan con R05.",
    "PARTIALLY_RECOVERABLE": "Integrar las filas rescatadas y solicitar a la fuente las filas perdidas.",
    "NOT_RECOVERABLE_CORRUPT_METADATA": "Cuarentena: volver a descargar el archivo desde la fuente.",
    "NOT_RECOVERABLE_EMPTY_FILE": "Cuarentena: solicitar reenvío, el archivo no contiene registros.",
    "NOT_RECOVERABLE_UNSUPPORTED_FORMAT": "Cuarentena: el contenido no es un Parquet de viajes TLC.",
}


def classify(inv, cmp, mapping, salvage, service):
    """Asigna UNA categoría principal (por severidad) y conserva la lista completa de hallazgos."""
    issues = []
    status = inv["read_status"]
    # --- Errores físicos / de metadatos ---
    if status == "EMPTY":
        return "NOT_RECOVERABLE_EMPTY_FILE", [inv["error_message"]]
    if status in ("READ_ERROR", "DECODE_ERROR", "ROW_COUNT_MISMATCH"):
        if not inv["magic_header"] or not inv["magic_footer"]:
            if inv["magic_header"] and not inv["magic_footer"]:
                return "NOT_RECOVERABLE_CORRUPT_METADATA", ["Firma PAR1 al inicio pero no al final: archivo truncado, footer perdido."]
            return "NOT_RECOVERABLE_UNSUPPORTED_FORMAT", ["El archivo no tiene la firma PAR1 de Parquet."]
        if salvage and salvage["rows_recovered"] > 0:
            issues.append(f"Row groups rescatados {salvage['row_groups_ok']}/{salvage['row_groups_total']}; "
                          f"filas rescatadas {salvage['rows_recovered']}, perdidas {salvage['rows_lost']}.")
            category = "PARTIALLY_RECOVERABLE"
        else:
            return "NOT_RECOVERABLE_CORRUPT_METADATA", [inv["error_message"] or "Ningún row group legible."]
    else:
        category = None
    # --- Contrato de viajes ---
    if service == "fhv":
        return "NOT_RECOVERABLE_UNSUPPORTED_FORMAT", issues + ["Archivo FHV (no High Volume): no trae tarifa ni total, no cumple el contrato. El caso exige fhvhv_tripdata."]
    if service == "unknown" or mapping is None:
        return "NOT_RECOVERABLE_UNSUPPORTED_FORMAT", issues + ["El esquema no corresponde a ningún contrato de viajes TLC."]
    resolved_critical = [c for c in CRITICAL_SOURCE_CONCEPTS if mapping.get(c)]
    if not resolved_critical:
        return "NOT_RECOVERABLE_UNSUPPORTED_FORMAT", issues + ["Ninguna columna crítica del contrato está presente."]
    if cmp["missing"]:
        issues.append("Columnas faltantes: " + ", ".join(m["column"] for m in cmp["missing"]))
    if cmp["type_mismatch"]:
        issues.append("Tipos distintos: " + ", ".join(f"{t['column']}({t['actual_type']}≠{'/'.join(t['expected_types'])})" for t in cmp["type_mismatch"]))
    if cmp["renamed"]:
        issues.append("Nombres equivalentes: " + ", ".join(f"{r['actual']}→{r['expected']}" for r in cmp["renamed"]))
    if cmp["extra"]:
        issues.append("Columnas no documentadas: " + ", ".join(cmp["extra"]))
    if category:                                                 # PARTIALLY_RECOVERABLE tiene prioridad
        return category, issues
    if cmp["missing"]:
        return "RECUPERABLE_MISSING_COLUMNS", issues
    if cmp["type_mismatch"]:
        return "RECUPERABLE_TYPE_CASTING", issues
    if cmp["renamed"] or cmp["extra"]:
        return "RECUPERABLE_SCHEMA_MISMATCH", issues
    return "VALID", issues


# =============================================================================
# 5. HOMOLOGACIÓN AL ESQUEMA CANÓNICO
# =============================================================================
def _clean_numeric_sql(col_sql):
    """'$1,250.50 ' -> '1250.50' (SQL). El origen es NYC (en-US): ',' es separador de miles.
    Cadena vacía -> NULL: es ausencia, no error de tipo."""
    return f"nullif(regexp_replace(trim({col_sql}), '[$,\\\\s]', ''), '')"


def _cast_to(src_col, src_type, target, ts_as_long):
    """Convierte una columna al tipo canónico. Devuelve la expresión convertida.
    Se usa try_cast: devuelve NULL si el valor no se puede convertir, con ANSI activo o no
    (serverless trae ANSI activo y un cast normal haría fallar todo el proceso)."""
    from pyspark.sql import functions as F
    c = f"`{src_col}`"
    if target == "timestamp":
        if ts_as_long and src_type == "bigint":                  # INT64 nanosegundos -> microsegundos
            return F.expr(f"timestamp_micros(try_cast({c} / 1000 as bigint))")
        return F.expr(f"try_cast({c} as timestamp)")
    if src_type == "string" and target != "string":
        c = _clean_numeric_sql(c)
    if target.startswith("decimal"):
        return F.expr(f"try_cast(round(try_cast({c} as double), 2) as {target})")   # normalización monetaria a 2 decimales
    if target == "int":
        if src_type in ("string", "double", "float"):
            return F.expr(f"try_cast(try_cast({c} as double) as int)")
        return F.expr(f"try_cast({c} as int)")
    if target == "string":
        return F.expr(f"trim(cast({c} as string))")
    return F.expr(f"try_cast({c} as {target})")


def to_canonical(df, service, mapping, actual_types, meta, canonical, process_id, ts_as_long=False):
    """Construye el DataFrame bronze en esquema canónico.
    - Solo se seleccionan las columnas mapeadas (lectura selectiva / column pruning).
    - Las columnas inexistentes en el servicio se crean con NULL tipado.
    - _cast_errors guarda 'columna=valor_original' cuando un valor no nulo no pudo convertirse."""
    from pyspark.sql import functions as F
    exprs, err_checks = [], []
    for col in canonical["columns"]:
        name, target = col["name"], col["type"]
        if col["kind"] != "mapped":
            continue
        src_name = mapping.get(name)
        src_def = col["sources"].get(service)
        if isinstance(src_def, dict) and src_def.get("expr") == "fhvhv_total_amount_formula":
            continue                                             # se calcula después
        if src_name is None:
            exprs.append(F.lit(None).cast(target).alias(name))  # NULL controlado
            continue
        st = actual_types[src_name]
        converted = _cast_to(src_name, st, target, ts_as_long)
        exprs.append(converted.alias(name))
        raw = F.trim(F.col(f"`{src_name}`").cast("string"))
        err_checks.append(F.when(raw.isNotNull() & (raw != "") & converted.isNull(),
                                 F.concat(F.lit(f"{name}="), raw)))
    # Total FHVHV reconstruido (fórmula documentada en canonical_schema_trips.json)
    if service == "fhvhv":
        f = canonical["fhvhv_total_amount_formula"]
        names = {norm(n): n for n in actual_types}
        parts = []
        for comp in f["components"]:
            real = names.get(norm(comp))
            if real:
                parts.append(f"coalesce(try_cast(`{real}` as double), 0D)")
        base_real = names.get(norm(f["required_component"]))
        if parts and base_real:
            total = (f"CASE WHEN `{base_real}` IS NULL THEN NULL "
                     f"ELSE try_cast(round({' + '.join(parts)}, 2) as {canonical['money_type']}) END")
            exprs.append(F.expr(total).alias("total_amount"))
        else:
            exprs.append(F.lit(None).cast(canonical["money_type"]).alias("total_amount"))
    cast_errors = F.filter(F.array(*err_checks), lambda x: x.isNotNull()) if err_checks else F.array().cast("array<string>")
    out = df.select(
        *exprs,
        F.lit(service).alias("service_type"),
        F.lit(meta["partition_year"]).cast("int").alias("year"),
        F.lit(meta["partition_month"]).cast("int").alias("month"),
        F.lit(meta["relative_path"]).alias("source_file"),
        F.lit(meta["source_priority"]).cast("int").alias("source_priority"),
        F.current_timestamp().alias("ingestion_timestamp"),
        F.lit(process_id).alias("process_id"),
        cast_errors.alias("_cast_errors"))
    # Orden final = orden del contrato canónico (facilita unionByName y la lectura)
    order = [c["name"] for c in canonical["columns"] if c["name"] in out.columns]
    return out.select(*order, "_cast_errors")


# =============================================================================
# 6. ORQUESTACIÓN: DIAGNÓSTICO + BRONZE + CUARENTENA DE ARCHIVOS
# =============================================================================
def diagnose_and_build_bronze(spark, cfg, ctx, inventory_rows, logger=None):
    """Recorre el inventario, clasifica cada archivo, integra los recuperables a bronze y
    envía los no recuperables a quarantine/files con su evidencia."""
    from pyspark.sql import functions as F
    from .extract import read_parquet_safe
    expected, canonical = load_contracts(cfg)
    process_id = ctx["process_id"]
    p = cfg["_paths"]
    frac = float(cfg["processing"].get("sample_fraction", 1.0))
    integrate_synth = cfg["processing"].get("integrate_synthetic_recoverable", True)
    diagnostics, frames = [], []
    for inv in inventory_rows:
        service = inv["service_type"]
        diag = {"process_id": process_id, "file_name": inv["file_name"], "relative_path": inv["relative_path"],
                "source_system": inv["source_system"], "service_type": service, "read_status": inv["read_status"],
                "missing_columns": None, "extra_columns": None, "type_mismatches": None, "renamed_columns": None,
                "mapping": None, "salvage": None, "records_in_file": inv["footer_rows"] if inv["footer_rows"] is not None else inv["record_count"],
                "records_integrated": 0, "records_lost": 0, "category": None, "issues": None,
                "disposition": None, "recommended_action": None, "error_message": inv["error_message"],
                "processed_at": utc_now().replace(tzinfo=None)}
        salvage, cmp, mapping, read_path, ts_as_long = None, None, None, inv["file_path"], inv["read_mode"] == "NANOS_AS_LONG"
        # (a) Rescate si Spark no pudo leer/decodificar todo pero hay firma Parquet
        if inv["read_status"] in ("READ_ERROR", "DECODE_ERROR", "ROW_COUNT_MISMATCH") and inv["magic_header"] and inv["magic_footer"]:
            out = os.path.join(p["bronze"], "_recovered", inv["relative_path"].replace("/", "__"))
            salvage = salvage_row_groups(inv["file_path"], out)
            diag["salvage"] = json.dumps(salvage, ensure_ascii=False)
            if salvage["recovered_path"]:
                read_path = salvage["recovered_path"]
                ts_as_long = False
        # (b) Comparación de esquema si hay algo legible
        df = None
        if inv["read_status"] in ("OK",) or (salvage and salvage["recovered_path"]):
            try:
                df, mode = read_parquet_safe(spark, read_path)
                ts_as_long = ts_as_long or mode == "NANOS_AS_LONG"
                actual_fields = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
                if service in expected:
                    cmp = compare_schema(actual_fields, expected[service], ts_as_long)
                    mapping = resolve_mapping(actual_fields, service, canonical)
                    diag.update(missing_columns=json.dumps(cmp["missing"]), extra_columns=json.dumps(cmp["extra"]),
                                type_mismatches=json.dumps(cmp["type_mismatch"]), renamed_columns=json.dumps(cmp["renamed"]),
                                mapping=json.dumps(mapping))
            except Exception as e:
                diag["error_message"] = f"{type(e).__name__}: {str(e).splitlines()[0]}"[:400]
                df = None
        category, issues = classify(inv, cmp or {"missing": [], "extra": [], "type_mismatch": [], "renamed": []},
                                    mapping, salvage, service)
        diag["category"], diag["issues"] = category, " | ".join(i for i in issues if i)
        diag["recommended_action"] = RECOMMENDED_ACTION[category]
        recoverable = not category.startswith("NOT_RECOVERABLE")
        # Los archivos sintéticos son copias de viajes reales: si se integraran a producción duplicarían ingresos.
        # Se recuperan igual (para demostrar la estrategia) pero en una tabla bronze aparte.
        is_test = inv["source_system"] == "synthetic_test" and not integrate_synth
        if recoverable and df is not None:
            actual_types = {f.name: f.dataType.simpleString() for f in df.schema.fields}
            if ts_as_long:
                try_conf(spark, "spark.sql.legacy.parquet.nanosAsLong", "true")
            src = df.sample(fraction=frac, seed=cfg["processing"]["sample_seed"]) if frac < 1.0 else df
            frames.append((to_canonical(src, service, mapping, actual_types, inv, canonical, process_id, ts_as_long), ts_as_long, is_test))
            diag["disposition"] = "RECOVERED_TEST_ONLY" if is_test else "INTEGRATED_TO_BRONZE"
            diag["records_lost"] = salvage["rows_lost"] if salvage else 0
        else:
            diag["disposition"] = "QUARANTINED"
            diag["records_lost"] = diag["records_in_file"] or 0
            qdir = os.path.join(p["quarantine"], "files", category)
            os.makedirs(qdir, exist_ok=True)
            copy_file(inv["file_path"], os.path.join(qdir, inv["relative_path"].replace("/", "__")))  # copia: raw queda intacto
        diagnostics.append(diag)
        if logger:
            logger.info(f"{category:<36} {diag['disposition']:<22} {inv['relative_path']}")
    # --- Escritura de bronze: producción (trips) y pruebas sintéticas (_synthetic_tests) ---
    bronze_path = os.path.join(p["bronze"], "trips")
    test_path = os.path.join(p["bronze"], "_synthetic_tests")
    counts = {}
    for path, group in ((bronze_path, [f for f in frames if not f[2]]), (test_path, [f for f in frames if f[2]])):
        if not group:
            continue
        if any(t for _, t, _ in group):                         # timestamps en ns: nanosAsLong activo al escribir
            try_conf(spark, "spark.sql.legacy.parquet.nanosAsLong", "true")
        union = group[0][0]
        for f, _, _ in group[1:]:
            union = union.unionByName(f)
        (union.write.mode("overwrite")
              .option("partitionOverwriteMode", "static")          # se reconstruye completo en cada corrida
              .option("maxRecordsPerFile", cfg["spark"]["max_records_per_file"])
              .partitionBy("service_type", "year", "month")
              .parquet(path))
        try_conf(spark, "spark.sql.legacy.parquet.nanosAsLong", "false")
        # Filas integradas por archivo (conciliación archivo -> bronze)
        counts.update({r["source_file"]: r["count"] for r in spark.read.parquet(path).groupBy("source_file").count().collect()})
    for d in diagnostics:
        d["records_integrated"] = counts.get(d["relative_path"], 0)
    return diagnostics, bronze_path


def diagnostics_dataframe(spark, diagnostics):
    """DataFrame de diagnóstico de esquemas (audit/schema_diagnostics)."""
    from pyspark.sql import types as T
    cols = ["process_id", "file_name", "relative_path", "source_system", "service_type", "read_status", "category",
            "disposition", "records_in_file", "records_integrated", "records_lost", "missing_columns", "extra_columns",
            "type_mismatches", "renamed_columns", "mapping", "salvage", "issues", "recommended_action", "error_message", "processed_at"]
    types = {"records_in_file": T.LongType(), "records_integrated": T.LongType(), "records_lost": T.LongType(), "processed_at": T.TimestampType()}
    schema = T.StructType([T.StructField(c, types.get(c, T.StringType())) for c in cols])
    return spark.createDataFrame([tuple(d.get(c) for c in cols) for d in diagnostics], schema)


def homologation_matrix(spark, cfg):
    """Matriz de homologación (concepto canónico x servicio) para mostrar y documentar."""
    _, canonical = load_contracts(cfg)
    rows = []
    for c in canonical["columns"]:
        if c["kind"] == "mapped":
            def fmt(v):
                if v is None:
                    return "NULL controlado"
                if isinstance(v, dict):
                    return " + ".join(canonical["fhvhv_total_amount_formula"]["components"])
                return " | ".join(v)
            rows.append((c["name"], c["type"], fmt(c["sources"]["yellow"]), fmt(c["sources"]["green"]), fmt(c["sources"]["fhvhv"])))
        else:
            rows.append((c["name"], c["type"], c["kind"], c["kind"], c["kind"]))
    return spark.createDataFrame(rows, ["concepto_canonico", "tipo", "yellow", "green", "fhvhv"])
