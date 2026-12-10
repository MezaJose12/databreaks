"""
utils.py - Utilidades transversales del pipeline (versión Databricks).

Contiene: carga de configuración, rutas por capa, process_id, sesión Spark,
logs, hashes, almacenamiento en Volumes de Unity Catalog, caché compatible
con serverless y funciones de presentación (formato 1,520.00 solo para mostrar).

Notas de Databricks:
- Los datos viven en un Volume (/Volumes/<catalogo>/<esquema>/<volume>/...): Spark y
  Python (os, open, pyarrow) leen y escriben la misma ruta.
- Un Volume no admite escrituras aleatorias ni "append" desde Python: los archivos se
  escriben completos (o se arman en /tmp y se copian).
- En serverless no existen sparkContext, cache()/persist() ni varias configuraciones de
  Spark; por eso cada una se intenta y, si no se puede, se usa una alternativa.
"""
import os                      # Rutas y variables de entorno
import json                    # Lectura/escritura de metadatos JSON
import uuid                    # Parte aleatoria del process_id
import shutil                  # Copias de archivos y carpetas
import hashlib                 # SHA-256 de archivos y esquemas
import logging                 # Logs a consola y archivo
import tempfile                # Carpeta local para logs y archivos temporales
from datetime import datetime, timezone  # Marcas de tiempo en UTC

import yaml                    # Lectura de config/etl_config.yaml

# Capas obligatorias de la arquitectura (caso de estudio)
LAYERS = ["raw", "bronze", "silver", "gold", "quarantine", "audit"]


def on_databricks():
    """True si el código corre dentro de Databricks (notebook o job)."""
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


# =============================================================================
# 1. CONFIGURACIÓN Y RUTAS
# =============================================================================
def load_config(config_path):
    """Lee el YAML de configuración y agrega las rutas calculadas de cada capa."""
    with open(config_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)                       # diccionario con todos los parámetros
    # Raíz del proyecto = carpeta que contiene config/ (código, metadata y sql)
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(config_path)))
    cfg["_project_root"] = project_root
    cfg["_paths"] = build_paths(project_root, cfg.get("environment", {}).get("data_root"))
    return cfg


def build_paths(project_root, data_root=None):
    """Diccionario {capa: ruta absoluta} más metadata, sql y logs.
    data_root (Volume) separa los datos del código: el código está en el Workspace (Git folder)
    y los datos en el Volume. Sin data_root, los datos quedan en <proyecto>/data."""
    data = os.path.join(data_root, "data") if data_root else os.path.join(project_root, "data")
    paths = {layer: os.path.join(data, layer) for layer in LAYERS}
    paths["data"] = data
    paths["metadata"] = os.path.join(project_root, "metadata")
    paths["sql"] = os.path.join(project_root, "sql")
    paths["logs"] = os.path.join(paths["audit"], "logs")
    paths["work"] = os.path.join(data, "_work")       # resultados intermedios (reemplazo de cache en serverless)
    return paths


def ensure_layout(cfg):
    """Crea las carpetas de todas las capas (idempotente: exist_ok=True)."""
    for key, p in cfg["_paths"].items():
        if key not in ("metadata", "sql"):           # código: ya existe y puede ser de solo lectura
            os.makedirs(p, exist_ok=True)


def load_json(path):
    """Lee un archivo JSON con soporte de tildes."""
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def save_json(obj, path):
    """Guarda un objeto como JSON legible (indent=2, UTF-8). Escritura completa (compatible con Volumes)."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, ensure_ascii=False, default=str)


def copy_file(src, dst):
    """Copia solo el contenido (copy2/copystat no siempre se permiten en un Volume)."""
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    shutil.copyfile(src, dst)


# =============================================================================
# 2. PROCESS_ID Y CONTEXTO DE EJECUCIÓN
# =============================================================================
def utc_now():
    """Fecha/hora actual en UTC con zona horaria explícita (evita utcnow() deprecado)."""
    return datetime.now(timezone.utc)


def new_process_id():
    """process_id único: fecha UTC + 8 caracteres aleatorios. Ej: P20261126T193000_a1b2c3d4"""
    return f"P{utc_now().strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:8]}"


def start_process(cfg, process_id=None):
    """Crea (o reutiliza) el contexto de la ejecución.
    El mismo process_id se comparte entre los 5 notebooks a través de
    data/audit/process_context.json."""
    ctx = {
        "process_id": process_id or new_process_id(),
        "started_at": utc_now().isoformat(),
        "config_hash": sha256_text(json.dumps({k: v for k, v in cfg.items() if not k.startswith("_")}, sort_keys=True, default=str)),
        "phases": {},
    }
    save_json(ctx, os.path.join(cfg["_paths"]["audit"], "process_context.json"))
    return ctx


def load_process(cfg):
    """Recupera el contexto creado en el notebook 01. Falla con un mensaje claro si no existe."""
    path = os.path.join(cfg["_paths"]["audit"], "process_context.json")
    if not os.path.exists(path):
        raise FileNotFoundError("No existe process_context.json: ejecute primero el notebook 01_extraccion.")
    return load_json(path)


def mark_phase(cfg, ctx, phase, status, **metrics):
    """Registra el resultado de una fase en el contexto y en el historial audit/process_runs.jsonl."""
    ctx["phases"][phase] = {"status": status, "finished_at": utc_now().isoformat(), **metrics}
    save_json(ctx, os.path.join(cfg["_paths"]["audit"], "process_context.json"))
    line = {"process_id": ctx["process_id"], "phase": phase, "status": status,
            "finished_at": utc_now().isoformat(), **metrics}
    path = os.path.join(cfg["_paths"]["audit"], "process_runs.jsonl")
    # Un Volume no admite "append": se lee el historial y se reescribe completo con la nueva línea
    previous = open(path, "r", encoding="utf-8").read() if os.path.exists(path) else ""
    with open(path, "w", encoding="utf-8") as f:
        f.write(previous + json.dumps(line, ensure_ascii=False, default=str) + "\n")


# =============================================================================
# 3. LOGS
# =============================================================================
def _local_log_dir():
    return os.path.join(tempfile.gettempdir(), "etl_logs")


def get_logger(cfg, process_id, name="etl"):
    """Logger que escribe en consola y en un archivo local (/tmp/etl_logs/<process_id>.log).
    El archivo se escribe en disco local porque el log se va agregando línea por línea (append),
    algo que un Volume no permite; save_logs() lo copia completo a data/audit/logs al final."""
    os.makedirs(_local_log_dir(), exist_ok=True)
    logger = logging.getLogger(f"{name}.{process_id}")
    logger.setLevel(logging.INFO)
    if not logger.handlers:                                   # evita duplicar handlers al reejecutar la celda
        fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s", "%Y-%m-%d %H:%M:%S")
        fh = logging.FileHandler(os.path.join(_local_log_dir(), f"{process_id}.log"), encoding="utf-8")
        fh.setFormatter(fmt)
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        logger.addHandler(fh)
        logger.addHandler(sh)
        logger.propagate = False
    return logger


def save_logs(cfg):
    """Copia los logs locales a data/audit/logs (se llama en la celda de cierre de cada notebook)."""
    copied = []
    if os.path.isdir(_local_log_dir()):
        for name in os.listdir(_local_log_dir()):
            src = os.path.join(_local_log_dir(), name)
            dst = os.path.join(cfg["_paths"]["logs"], name)
            # Si el log ya existe en el Volume (otro notebook del mismo process_id), se concatena
            old = open(dst, "r", encoding="utf-8").read() if os.path.exists(dst) else ""
            new = open(src, "r", encoding="utf-8").read()
            if not old.endswith(new):
                with open(dst, "w", encoding="utf-8") as f:
                    f.write(old + new)
            open(src, "w").close()                       # el contenido ya está en el Volume
            copied.append(dst)
    return copied


# =============================================================================
# 4. HASHES
# =============================================================================
def sha256_file(path, block=1 << 20):
    """SHA-256 de un archivo leyendo en bloques de 1 MB (no carga el archivo completo en memoria)."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(block), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_text(text):
    """SHA-256 de un texto."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def schema_hash(struct_type):
    """Huella del esquema: nombres y tipos en orden. Dos archivos con el mismo hash tienen el mismo esquema."""
    signature = "|".join(f"{f.name}:{f.dataType.simpleString()}" for f in struct_type.fields)
    return sha256_text(signature)[:16]


# =============================================================================
# 5. SESIÓN SPARK
# =============================================================================
def try_conf(spark, key, value):
    """Aplica una configuración de Spark si el entorno lo permite (serverless rechaza muchas).
    Devuelve True si quedó aplicada."""
    try:
        spark.conf.set(key, str(value))
        return True
    except Exception:
        return False


def get_spark(cfg):
    """En Databricks reutiliza la sesión del notebook (no se puede crear otra ni fijar memoria o master)
    y aplica las optimizaciones que el entorno permita. Fuera de Databricks crea una sesión local."""
    from pyspark.sql import SparkSession
    s = cfg["spark"]
    wanted = {
        # Particiones de shuffle ajustadas al volumen (200 por defecto = archivos pequeños)
        "spark.sql.shuffle.partitions": s["shuffle_partitions"],
        # Adaptive Query Execution: une particiones pequeñas y optimiza joins en ejecución
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        # Predicate pushdown y lectura vectorizada de Parquet (valores por defecto, explícitos para documentarlos)
        "spark.sql.parquet.filterPushdown": "true",
        "spark.sql.parquet.enableVectorizedReader": "true",
        # Zona horaria fija: los timestamps no se desplazan al guardar/cargar
        "spark.sql.session.timeZone": s["session_timezone"],
        # ANSI desactivado si se puede. El código usa try_cast, así que funciona igual con ANSI activo
        "spark.sql.ansi.enabled": "false",
    }
    if on_databricks():
        spark = SparkSession.builder.getOrCreate()
    else:
        builder = (SparkSession.builder.appName(s["app_name"]).master(s.get("master", "local[*]"))
                   .config("spark.driver.memory", s.get("driver_memory", "4g"))
                   .config("spark.ui.showConsoleProgress", "false"))
        spark = builder.getOrCreate()
    applied = {k: try_conf(spark, k, v) for k, v in wanted.items()}
    cfg["_spark_conf_applied"] = applied                       # se muestra en el notebook como evidencia
    try:
        spark.sparkContext.setLogLevel("FATAL")                # no existe en serverless (Spark Connect)
    except Exception:
        pass
    return spark


def prepare_storage(spark, cfg):
    """Crea (si no existen) el esquema y el Volume de Unity Catalog donde viven los datos.
    Idempotente: CREATE ... IF NOT EXISTS."""
    d = cfg["database"]
    if not on_databricks():
        return None
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{d['catalog']}`.`{d['schema']}`")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS `{d['catalog']}`.`{d['schema']}`.`{d['volume']}`")
    return f"/Volumes/{d['catalog']}/{d['schema']}/{d['volume']}"


# =============================================================================
# 6. CACHÉ COMPATIBLE CON SERVERLESS
# Serverless no permite cache()/persist(). La alternativa equivalente es "materializar":
# escribir el resultado intermedio en Parquet dentro del Volume y volver a leerlo. Corta el
# linaje (las ventanas y joins no se recalculan) igual que persist(). En un clúster clásico
# se usa persist(MEMORY_AND_DISK), que es más rápido.
# =============================================================================
def _can_persist(cfg):
    mode = cfg["processing"].get("cache_mode", "auto")
    if mode == "persist":
        return True
    if mode == "materialize":
        return False
    # auto: serverless no tiene sparkContext; un clúster clásico sí
    from pyspark.sql import SparkSession
    try:
        SparkSession.builder.getOrCreate().sparkContext
        return True
    except Exception:
        return False


def materialize(spark, df, cfg, name):
    """Calcula df una sola vez y devuelve un DataFrame reutilizable (persist o Parquet intermedio)."""
    if _can_persist(cfg):
        from pyspark import StorageLevel
        out = df.persist(StorageLevel.MEMORY_AND_DISK)
        out.count()                                             # fuerza el cálculo ahora
        return out
    path = os.path.join(cfg["_paths"]["work"], name)
    df.write.mode("overwrite").parquet(path)
    return spark.read.parquet(path)


def release(df, cfg, name):
    """Libera lo que dejó materialize()."""
    if _can_persist(cfg):
        try:
            df.unpersist()
        except Exception:
            pass
    else:
        shutil.rmtree(os.path.join(cfg["_paths"]["work"], name), ignore_errors=True)


def small_cache(df, cfg):
    """cache() para tablas pequeñas (catálogo de zonas, perfil); en serverless no hace nada."""
    if _can_persist(cfg):
        try:
            return df.cache()
        except Exception:
            return df
    return df


# =============================================================================
# 7. PRESENTACIÓN (formato regional SOLO para mostrar)
# =============================================================================
def money_view(df, money_cols, decimals=2, symbol="$"):
    """Devuelve una copia del DataFrame con columnas monetarias como texto '$1,520.00'.
    format_number usa separador de miles ',' y decimal '.', que es como se leen
    los dólares tanto en Nueva York (origen) como en Ecuador (contexto del grupo).
    Los datos guardados siguen siendo DECIMAL: esto es solo una vista."""
    from pyspark.sql import functions as F
    out = df
    for c in money_cols:
        if c in df.columns:
            out = out.withColumn(c, F.concat(F.lit(symbol), F.format_number(F.col(c).cast("double"), decimals)))
    return out


def number_view(df, cols, decimals=2):
    """Igual que money_view pero sin símbolo (conteos, porcentajes, millas)."""
    from pyspark.sql import functions as F
    out = df
    for c in cols:
        if c in df.columns:
            out = out.withColumn(c, F.format_number(F.col(c).cast("double"), decimals))
    return out


def show(df, n=10, money_cols=(), number_cols=(), int_cols=(), truncate=False):
    """df.show() con formato de miles para que la evidencia se lea bien en el notebook."""
    v = money_view(df, money_cols)
    v = number_view(v, number_cols)
    v = number_view(v, int_cols, decimals=0)
    v.show(n, truncate=truncate)
