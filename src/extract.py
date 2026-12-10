"""
extract.py - Fase 1: Extracción.

1. Descarga los Parquet oficiales de NYC TLC a la capa raw (sin modificarlos).
2. Descarga el catálogo de zonas (taxi_zone_lookup.csv) para integridad referencial.
3. Trae los archivos dañados del repositorio Apache Parquet Testing.
4. Genera archivos problemáticos controlados (vacío, truncado, CSV disfrazado...).
5. Lee CADA archivo de forma individual con Spark y construye audit_file_inventory.

La descarga es idempotente: si el archivo ya existe con tamaño > 0 no se vuelve a bajar.
"""
import os                     # rutas y tamaños
import re                     # extraer servicio/año/mes del nombre del archivo
import glob                   # recorrer la capa raw
import time                   # espera entre reintentos
import shutil                 # copiar archivos
import tempfile               # carpeta temporal para el clone de GitHub
import subprocess             # git clone
import traceback              # texto completo de la excepción

from .utils import sha256_file, schema_hash, utc_now, save_json, copy_file, try_conf

TLC_NAME = re.compile(r"(yellow|green|fhvhv|fhv)_tripdata_(\d{4})-(\d{2})")   # patrón de nombres oficiales (fhv se reconoce para poder rechazarlo con motivo claro)
SERVICES = ("yellow", "green", "fhvhv")


# =============================================================================
# 1. DESCARGA
# =============================================================================
def tlc_file_name(service, year, month):
    """Nombre oficial: yellow_tripdata_2023-01.parquet"""
    return f"{service}_tripdata_{year:04d}-{month:02d}.parquet"


def raw_tlc_path(cfg, service, year, month):
    """Ruta particionada exigida por el caso: raw/yellow/year=2023/month=01/archivo.parquet"""
    return os.path.join(cfg["_paths"]["raw"], service, f"year={year:04d}", f"month={month:02d}",
                        tlc_file_name(service, year, month))


def download_file(url, dest, timeout=600, retries=3, logger=None):
    """Descarga por bloques a un archivo temporal LOCAL y, al terminar, lo copia completo al destino.
    Así un corte de red nunca deja un Parquet a medias con el nombre final (y el Volume solo
    recibe escrituras completas, que es lo que admite)."""
    import requests                                           # solo se necesita en esta función
    if os.path.exists(dest) and os.path.getsize(dest) > 0:
        return {"url": url, "dest": dest, "status": "SKIPPED_EXISTS", "error": None}   # idempotencia
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    tmp = os.path.join(tempfile.gettempdir(), "etl_downloads", os.path.basename(dest) + ".part")
    os.makedirs(os.path.dirname(tmp), exist_ok=True)
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            with requests.get(url, stream=True, timeout=timeout) as r:
                r.raise_for_status()                          # 403/404 -> excepción controlada
                with open(tmp, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1 << 20):
                        f.write(chunk)
            copy_file(tmp, dest)                              # el destino solo aparece cuando está completo
            os.remove(tmp)
            return {"url": url, "dest": dest, "status": "DOWNLOADED", "error": None}
        except Exception as e:                                 # se registra y se reintenta
            last_error = f"{type(e).__name__}: {e}"
            if logger:
                logger.warning(f"Intento {attempt}/{retries} falló para {url}: {last_error}")
            time.sleep(3 * attempt)
    if os.path.exists(tmp):
        os.remove(tmp)
    return {"url": url, "dest": dest, "status": "FAILED", "error": last_error}


def download_tlc_files(cfg, logger=None):
    """Descarga todos los archivos listados en config > sources.files."""
    src = cfg["sources"]
    results = []
    for item in src["files"]:
        s, y, m = item["service"], int(item["year"]), int(item["month"])
        url = f"{src['tlc_base_url']}/{tlc_file_name(s, y, m)}"
        res = download_file(url, raw_tlc_path(cfg, s, y, m), src["download_timeout_seconds"], src["download_retries"], logger)
        res.update({"service_type": s, "year": y, "month": m})
        results.append(res)
        if logger:
            logger.info(f"{res['status']:<15} {tlc_file_name(s, y, m)}")
    return results


def download_zone_lookup(cfg, logger=None):
    """Catálogo oficial de zonas TLC (LocationID, Borough, Zone, service_zone)."""
    dest = os.path.join(cfg["_paths"]["raw"], "reference", "taxi_zone_lookup.csv")
    res = download_file(cfg["sources"]["zone_lookup_url"], dest, 120, cfg["sources"]["download_retries"], logger)
    if logger:
        logger.info(f"{res['status']:<15} taxi_zone_lookup.csv")
    return res


def _fetch_bad_parquet_api(bp, dest, logger=None):
    """Alternativa sin git: lista bad_data con la API de GitHub y descarga cada archivo de primer nivel."""
    import requests
    api = bp.get("api_url", "https://api.github.com/repos/apache/parquet-testing/contents/bad_data")
    r = requests.get(api, timeout=60)
    r.raise_for_status()
    for item in r.json():
        if item.get("type") == "file" and item.get("download_url"):
            res = download_file(item["download_url"], os.path.join(dest, item["name"]), 120, 3, logger)
            if res["status"] == "FAILED":
                raise RuntimeError(f"{item['name']}: {res['error']}")


def fetch_bad_parquet(cfg, logger=None):
    """Trae la carpeta bad_data del repositorio Apache Parquet Testing.
    Primero con git (sparse checkout); si el entorno no tiene git (p. ej. serverless), con la API de GitHub."""
    bp = cfg["sources"]["bad_parquet"]
    dest = os.path.join(cfg["_paths"]["raw"], "bad_parquet", "apache_parquet_testing")
    if os.path.isdir(dest) and glob.glob(os.path.join(dest, "*.parquet")):
        return {"status": "SKIPPED_EXISTS", "dest": dest, "files": sorted(os.listdir(dest))}
    os.makedirs(dest, exist_ok=True)
    if not shutil.which("git"):
        try:
            _fetch_bad_parquet_api(bp, dest, logger)
            status = "DOWNLOADED_API"
        except Exception as e:
            status = f"FAILED: {e}"
        if logger:
            logger.info(f"Apache Parquet Testing -> {status}")
        return {"status": status, "dest": dest, "files": sorted(os.listdir(dest))}
    tmp = tempfile.mkdtemp(prefix="parquet_testing_")
    try:
        subprocess.run(["git", "clone", "--depth", "1", "--filter=blob:none", "--sparse", bp["repo_url"], tmp],
                       check=True, capture_output=True, text=True)
        subprocess.run(["git", "-C", tmp, "sparse-checkout", "set", bp["repo_subdir"]], check=True, capture_output=True, text=True)
        src_dir = os.path.join(tmp, bp["repo_subdir"])
        for name in os.listdir(src_dir):                       # archivos de primer nivel + README
            p = os.path.join(src_dir, name)
            if os.path.isfile(p):
                copy_file(p, os.path.join(dest, name))
        if bp.get("include_variants") and os.path.isdir(os.path.join(src_dir, "variants")):
            shutil.copytree(os.path.join(src_dir, "variants"), os.path.join(dest, "variants"), dirs_exist_ok=True,
                            copy_function=shutil.copyfile)
        status = "DOWNLOADED"
    except Exception as e:
        try:                                                    # git falló (red, permisos): se intenta por la API
            _fetch_bad_parquet_api(bp, dest, logger)
            status = "DOWNLOADED_API"
        except Exception as e2:
            status = f"FAILED: git={e}; api={e2}"
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    if logger:
        logger.info(f"Apache Parquet Testing -> {status}")
    return {"status": status, "dest": dest, "files": sorted(os.listdir(dest))}


# =============================================================================
# 2. ARCHIVOS PROBLEMÁTICOS CONTROLADOS
# Se crean con pyarrow porque se necesita controlar row groups, tipos y bytes
# exactos (es preparación de casos de prueba, no procesamiento del pipeline).
# =============================================================================
def generate_synthetic_bad_files(cfg, logger=None):
    """Crea 8 archivos que cubren todas las categorías de recuperación del caso."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    import pyarrow.compute as pc

    sb = cfg["sources"]["synthetic_base_file"]
    base = raw_tlc_path(cfg, sb["service"], int(sb["year"]), int(sb["month"]))
    final_out = os.path.join(cfg["_paths"]["raw"], "bad_parquet", "generated")
    os.makedirs(final_out, exist_ok=True)
    # Se arman en disco local: dañar un row group exige escribir en medio del archivo (seek),
    # algo que un Volume no permite. Al final se copian completos a raw/bad_parquet/generated.
    out = tempfile.mkdtemp(prefix="synthetic_bad_")
    if not os.path.exists(base):
        raise FileNotFoundError(f"Se necesita el archivo base {base} para generar los casos de prueba.")
    prefix = os.path.basename(base).replace(".parquet", "")   # yellow_tripdata_2023-01
    n = int(cfg["sources"]["synthetic_sample_rows"])
    pf = pq.ParquetFile(base)
    table = pf.read_row_group(0).slice(0, n * 4)               # solo una porción pequeña del archivo real
    manifest = []

    def add(name, category, description):
        manifest.append({"file_name": name, "expected_category": category, "description": description,
                         "derived_from": os.path.basename(base)})

    # 1) Archivo de 0 bytes
    name = f"{prefix}__empty_0bytes.parquet"
    open(os.path.join(out, name), "wb").close()
    add(name, "NOT_RECOVERABLE_EMPTY_FILE", "Archivo de 0 bytes (transferencia interrumpida antes de escribir).")

    # 2) Parquet válido pero sin registros
    name = f"{prefix}__schema_only_0rows.parquet"
    pq.write_table(table.slice(0, 0), os.path.join(out, name))
    add(name, "NOT_RECOVERABLE_EMPTY_FILE", "Parquet bien formado con esquema pero 0 filas.")

    # 3) CSV renombrado como .parquet
    name = f"{prefix}__csv_disguised.parquet"
    with open(os.path.join(out, name), "w", encoding="utf-8") as f:
        f.write("VendorID,tpep_pickup_datetime,total_amount\n1,2023-01-01 00:10:00,15.5\n")
    add(name, "NOT_RECOVERABLE_UNSUPPORTED_FORMAT", "Texto CSV con extensión .parquet (sin firma PAR1).")

    # 4) Archivo truncado (se pierde el footer con el esquema)
    tmp_full = os.path.join(out, "_tmp_full.parquet")
    pq.write_table(table.slice(0, n), tmp_full)
    data = open(tmp_full, "rb").read()
    name = f"{prefix}__truncated.parquet"
    with open(os.path.join(out, name), "wb") as f:
        f.write(data[: int(len(data) * 0.6)])                 # se corta al 60 %
    os.remove(tmp_full)
    add(name, "NOT_RECOVERABLE_CORRUPT_METADATA", "Primer 60 % de un Parquet válido: sin footer no hay esquema.")

    # 5) Nombres distintos para el mismo concepto + columna no documentada
    t = table.slice(n, n)
    renames = {"tpep_pickup_datetime": "TPEP_Pickup_DateTime", "tpep_dropoff_datetime": "TPEP_Dropoff_DateTime",
               "PULocationID": "pu_location_id", "DOLocationID": "do_location_id"}
    t = t.rename_columns([renames.get(c, c) for c in t.column_names])
    t = t.append_column("undocumented_col", pa.array(["x"] * t.num_rows))
    name = f"{prefix}__schema_mismatch.parquet"
    pq.write_table(t, os.path.join(out, name))
    add(name, "RECUPERABLE_SCHEMA_MISMATCH", "Columnas renombradas (mayúsculas/guiones) y una columna extra.")

    # 6) Columnas faltantes
    t = table.slice(2 * n, n)
    drop = [c for c in t.column_names if c.lower() in ("congestion_surcharge", "airport_fee", "improvement_surcharge", "tip_amount")]
    name = f"{prefix}__missing_columns.parquet"
    pq.write_table(t.drop(drop), os.path.join(out, name))
    add(name, "RECUPERABLE_MISSING_COLUMNS", f"Se eliminaron: {', '.join(drop)}.")

    # 7) Tipos incompatibles: importes como texto (con 'N/A' y '$1,250.50'), VendorID int32, timestamps en nanosegundos
    t = table.slice(3 * n, n)
    cols = {}
    for c in t.column_names:
        arr = t.column(c)
        if c in ("fare_amount", "total_amount", "tip_amount"):
            s = pc.cast(arr, pa.string()).to_pylist()
            for i in range(0, len(s), 250):                    # 0.4 % de valores no convertibles
                s[i] = "N/A"
            for i in range(7, len(s), 500):                    # formato con símbolo y miles (convertible)
                if s[i] not in (None, "N/A"):
                    s[i] = f"${float(s[i]):,.2f}"
            arr = pa.array(s, pa.string())
        elif c == "VendorID":
            arr = pc.cast(arr, pa.int32())
        elif pa.types.is_timestamp(arr.type):
            arr = pc.cast(arr, pa.timestamp("ns"))
        cols[c] = arr
    name = f"{prefix}__type_casting.parquet"
    pq.write_table(pa.table(cols), os.path.join(out, name), version="2.6", coerce_timestamps=None)
    add(name, "RECUPERABLE_TYPE_CASTING", "Importes como texto (incluye 'N/A'), VendorID int32 y timestamps INT64 en nanosegundos.")

    # 8) Varios row groups con uno dañado a propósito
    t = table.slice(0, n)
    name = f"{prefix}__partial_rowgroups.parquet"
    path = os.path.join(out, name)
    pq.write_table(t, path, row_group_size=max(1, n // 4))
    meta = pq.ParquetFile(path).metadata
    target = 2 if meta.num_row_groups > 2 else meta.num_row_groups - 1
    offset = meta.row_group(target).column(0).data_page_offset   # cabecera de la primera página del row group
    with open(path, "r+b") as f:
        f.seek(offset)
        f.write(b"\xff" * 64)                                 # se destruye la cabecera de página
    add(name, "PARTIALLY_RECOVERABLE", f"{meta.num_row_groups} row groups; el row group {target} fue dañado.")

    for m in manifest:
        copy_file(os.path.join(out, m["file_name"]), os.path.join(final_out, m["file_name"]))
    shutil.rmtree(out, ignore_errors=True)
    save_json(manifest, os.path.join(final_out, "_generated_manifest.json"))
    if logger:
        logger.info(f"Archivos sintéticos generados: {len(manifest)} en {final_out}")
    return manifest


# =============================================================================
# 3. LISTADO E IDENTIFICACIÓN DE ARCHIVOS RAW
# =============================================================================
def list_raw_files(cfg):
    """Recorre raw/ e identifica sistema de origen, servicio y partición de cada .parquet."""
    raw = cfg["_paths"]["raw"]
    files = []
    for path in sorted(glob.glob(os.path.join(raw, "**", "*.parquet"), recursive=True)):
        rel = os.path.relpath(path, raw).replace("\\", "/")
        name = os.path.basename(path)
        if rel.startswith("bad_parquet/generated/"):
            source_system, priority = "synthetic_test", 2
        elif rel.startswith("bad_parquet/"):
            source_system, priority = "apache_parquet_testing", 3
        else:
            source_system, priority = "nyc_tlc", 1
        m = TLC_NAME.search(name)
        service = m.group(1) if m else "unknown"
        # La partición se toma de la ruta (year=YYYY/month=MM) y, si no existe, del nombre del archivo
        py = re.search(r"year=(\d{4})", rel)
        pm = re.search(r"month=(\d{2})", rel)
        year = int(py.group(1)) if py else (int(m.group(2)) if m else None)
        month = int(pm.group(1)) if pm else (int(m.group(3)) if m else None)
        files.append({"source_system": source_system, "service_type": service, "file_name": name,
                      "file_path": path, "relative_path": rel, "partition_year": year,
                      "partition_month": month, "source_priority": priority})
    return files


# =============================================================================
# 4. DIAGNÓSTICO INDIVIDUAL CON SPARK (no detiene el pipeline)
# =============================================================================
def _short(e, limit=500):
    """Causa raíz legible de una excepción de Spark/Java (evita guardar el stack trace completo)."""
    text = str(e)
    causes = [l.strip()[len("Caused by: "):] for l in text.splitlines() if l.strip().startswith("Caused by:")]
    if causes:                                                 # la última 'Caused by' es la causa raíz
        return causes[-1][:limit]
    m = re.search(r"most recent failure: Lost task [^)]*\)[^:]*: ([^\n]+)", text)
    if m:
        return m.group(1).strip()[:limit]
    for line in text.splitlines():
        line = line.strip()
        if line and not line.startswith("at ") and "py4j" not in line.lower() and "An error occurred" not in line:
            return f"{type(e).__name__}: {line}"[:limit]
    return f"{type(e).__name__}: {text.splitlines()[0] if text else ''}"[:limit]


def _magic(path):
    """¿El archivo empieza y termina con la firma 'PAR1' de Parquet?"""
    size = os.path.getsize(path)
    if size < 8:
        return False, False
    with open(path, "rb") as f:
        head = f.read(4)
        f.seek(-4, os.SEEK_END)
        tail = f.read(4)
    return head == b"PAR1", tail == b"PAR1"


def _footer(path):
    """Lee el footer con pyarrow (inspección auxiliar): filas y row groups declarados."""
    try:
        import pyarrow.parquet as pq
        md = pq.ParquetFile(path).metadata
        return md.num_rows, md.num_row_groups, None
    except Exception as e:
        return None, None, _short(e)


def read_parquet_safe(spark, path):
    """Lee un Parquet con Spark. Si falla por timestamps en nanosegundos (no soportados por
    Spark 3.x) reintenta con spark.sql.legacy.parquet.nanosAsLong=true.
    Devuelve (DataFrame, read_mode) o lanza la excepción original."""
    try:
        df = spark.read.parquet(path)
        _ = df.schema                                          # fuerza la lectura del footer
        return df, "NORMAL"
    except Exception as e:
        if "NANOS" not in str(e).upper():
            raise
        # En serverless esta configuración puede no estar permitida: entonces se propaga el error y el
        # archivo pasa al rescate con pyarrow (que reescribe los timestamps en microsegundos).
        if not try_conf(spark, "spark.sql.legacy.parquet.nanosAsLong", "true"):
            raise
        try:
            df = spark.read.parquet(path)
            _ = df.schema
            return df, "NANOS_AS_LONG"
        finally:
            try_conf(spark, "spark.sql.legacy.parquet.nanosAsLong", "false")


def diagnose_file(spark, meta, cfg, process_id):
    """Diagnóstico de un archivo en 3 niveles: físico (bytes), metadatos (footer/esquema) y datos
    (conteo + decodificación completa). Siempre devuelve una fila de inventario, nunca lanza."""
    from pyspark.sql import functions as F
    path = meta["file_path"]
    size = os.path.getsize(path)
    head_ok, tail_ok = _magic(path)
    footer_rows, row_groups, footer_error = _footer(path) if size > 0 else (None, None, None)
    row = {**meta, "process_id": process_id, "file_size_mb": round(size / (1024 * 1024), 4),
           "file_sha256": sha256_file(path), "magic_header": head_ok, "magic_footer": tail_ok,
           "footer_rows": footer_rows, "row_groups": row_groups, "read_mode": None,
           "read_status": None, "error_stage": None, "record_count": None, "column_count": None,
           "schema_hash": None, "schema_json": None, "error_message": None,
           "processed_at": utc_now().replace(tzinfo=None)}
    if size == 0:
        row.update(read_status="EMPTY", error_stage="PHYSICAL", record_count=0, column_count=0,
                   error_message="Archivo de 0 bytes")
        return row
    stage = "SCHEMA"
    try:
        df, mode = read_parquet_safe(spark, path)
        row["read_mode"] = mode
        row["column_count"] = len(df.columns)
        row["schema_hash"] = schema_hash(df.schema)
        row["schema_json"] = df.schema.json()
        stage = "COUNT"
        if mode == "NANOS_AS_LONG":
            try_conf(spark, "spark.sql.legacy.parquet.nanosAsLong", "true")
        try:
            cnt = df.count()                                   # en Parquet suele usar solo metadatos
            row["record_count"] = cnt
            if cfg["processing"].get("full_scan_diagnostics", True) and cnt > 0:
                stage = "FULL_SCAN"
                # xxhash64 de todas las columnas obliga a decodificar cada página del archivo.
                # Se convierte a decimal ANTES de sumar: con ANSI activo una suma de bigint desborda y falla.
                df.select(F.sum(F.xxhash64(*[F.col(f"`{c}`") for c in df.columns]).cast("decimal(38,0)"))).collect()
        finally:
            try_conf(spark, "spark.sql.legacy.parquet.nanosAsLong", "false")
        if cnt == 0 and (footer_rows in (None, 0)):
            row.update(read_status="EMPTY", error_message="Parquet válido sin registros")
        elif footer_rows is not None and cnt != footer_rows:
            row.update(read_status="ROW_COUNT_MISMATCH", error_stage="COUNT",
                       error_message=f"Spark leyó {cnt} filas pero el footer declara {footer_rows} (pérdida silenciosa)")
        else:
            row["read_status"] = "OK"
    except Exception as e:
        row.update(read_status="READ_ERROR" if stage == "SCHEMA" else "DECODE_ERROR",
                   error_stage=stage, error_message=_short(e))
        if footer_error and not row["error_message"]:
            row["error_message"] = footer_error
    return row


def build_inventory(spark, cfg, process_id, logger=None):
    """Diagnostica todos los archivos raw. Un archivo dañado queda registrado y el ciclo continúa."""
    rows = []
    for meta in list_raw_files(cfg):
        r = diagnose_file(spark, meta, cfg, process_id)
        rows.append(r)
        if logger:
            logger.info(f"{r['read_status']:<18} {r['relative_path']}  filas={r['record_count']}  {r['error_message'] or ''}"[:220])
    return rows


INVENTORY_COLUMNS = ["process_id", "source_system", "service_type", "file_name", "file_path",
                     "file_size_mb", "partition_year", "partition_month", "read_status",
                     "record_count", "column_count", "schema_hash", "error_message", "processed_at",
                     # columnas adicionales de evidencia técnica
                     "relative_path", "file_sha256", "magic_header", "magic_footer", "footer_rows",
                     "row_groups", "read_mode", "error_stage", "source_priority"]


def inventory_dataframe(spark, rows):
    """Convierte la lista de diagnósticos en el DataFrame audit_file_inventory con tipos explícitos."""
    from pyspark.sql import types as T
    schema = T.StructType([
        T.StructField("process_id", T.StringType()), T.StructField("source_system", T.StringType()),
        T.StructField("service_type", T.StringType()), T.StructField("file_name", T.StringType()),
        T.StructField("file_path", T.StringType()), T.StructField("file_size_mb", T.DoubleType()),
        T.StructField("partition_year", T.IntegerType()), T.StructField("partition_month", T.IntegerType()),
        T.StructField("read_status", T.StringType()), T.StructField("record_count", T.LongType()),
        T.StructField("column_count", T.IntegerType()), T.StructField("schema_hash", T.StringType()),
        T.StructField("error_message", T.StringType()), T.StructField("processed_at", T.TimestampType()),
        T.StructField("relative_path", T.StringType()), T.StructField("file_sha256", T.StringType()),
        T.StructField("magic_header", T.BooleanType()), T.StructField("magic_footer", T.BooleanType()),
        T.StructField("footer_rows", T.LongType()), T.StructField("row_groups", T.IntegerType()),
        T.StructField("read_mode", T.StringType()), T.StructField("error_stage", T.StringType()),
        T.StructField("source_priority", T.IntegerType())])
    data = [tuple(r.get(c) for c in INVENTORY_COLUMNS) for r in rows]
    return spark.createDataFrame(data, schema)


def read_partitioned_folder(spark, cfg, service):
    """Lectura de la carpeta particionada completa (descubrimiento automático de year/month).
    Si los archivos tienen tipos distintos entre sí, Spark falla: esa es la evidencia de por qué
    el pipeline lee archivo por archivo y homologa después."""
    path = os.path.join(cfg["_paths"]["raw"], service)
    try:
        df = spark.read.parquet(path)                         # year y month aparecen como columnas de partición
        # Conteo por partición: no decodifica columnas de datos (usa los metadatos de los row groups)
        parts = [r.asDict() for r in df.groupBy("year", "month").count().orderBy("year", "month").collect()]
    except Exception as e:
        return {"service_type": service, "status": "FAILED", "df": None, "partitions": None, "error": _short(e),
                "file_errors": []}
    # OPTIMIZACIÓN: antes se decodificaba la carpeta completa (otra lectura total de ~45 M de filas, que el
    # inventario ya hace archivo por archivo). El conflicto de tipos aparece al abrir la primera página de
    # cada columna, así que basta con leer UNA fila de cada archivo con el esquema único de la carpeta.
    file_errors = []
    for f in sorted(glob.glob(os.path.join(path, "**", "*.parquet"), recursive=True)):
        try:
            spark.read.schema(df.schema).option("basePath", path).parquet(f).limit(1).collect()
        except Exception as e:
            file_errors.append({"file": os.path.relpath(f, path).replace("\\", "/"), "error": _short(e)})
    if file_errors:
        first = file_errors[0]
        return {"service_type": service, "status": "FAILED", "df": None, "partitions": parts,
                "error": f"{first['file']}: {first['error']}", "file_errors": file_errors}
    return {"service_type": service, "status": "OK", "df": df, "partitions": parts, "error": None, "file_errors": []}
