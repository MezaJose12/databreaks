# ETL avanzado con PySpark sobre Parquet – NYC TLC (versión Databricks)

**Proyecto II Parcial – Modelado Avanzado de Base de Datos · Grupo 03 · ESPE ITIN**

> **¿Primera vez? Lean `EMPIEZA_AQUI.md`**: es la guía paso a paso para ejecutarlo en Databricks.
> La versión para Google Colab + SQL Server está en la carpeta hermana `etl_spark_parquet_advanced`.

Pipeline ETL en PySpark que extrae archivos Parquet reales de NYC Taxi & Limousine Commission (yellow, green y FHVHV, 2020–2023)
y archivos dañados del repositorio Apache Parquet Testing. El pipeline diagnostica y clasifica cada archivo, reconstruye un esquema
canónico común, aplica 25 reglas de calidad, separa los registros válidos de los rechazados, genera métricas de auditoría y
carga el resultado en **Delta Lake** (Unity Catalog de Databricks).

```
raw ──► bronze ──► silver ──► gold ──► Delta Lake (workspace.nyc_tlc_etl.*)
 │        │          │
 │        │          └──► quarantine (registros rechazados + motivo)
 │        └──► quarantine/files (archivos no recuperables)
 └──► audit (inventario, diagnósticos, métricas, logs, conciliación)
```

---

## 1. Estructura

```
etl_spark_parquet_advanced_databricks/      (Workspace: Git folder o carpeta importada)
├── config/etl_config.yaml          parámetros externos (Volume, catálogo, umbrales)
├── metadata/                       contratos de esquema, esquema canónico y 25 reglas
├── notebooks/                      01 extracción · 02 diagnóstico · 03 transformación · 04 carga · 05 reporte
├── src/
│   ├── extract.py          descarga, archivos de prueba, diagnóstico e inventario
│   ├── schema_recovery.py  comparación de esquemas, clasificación, rescate, bronze canónico
│   ├── transformations.py  campos derivados, trip_id, duplicados, outliers, gold
│   ├── quality_rules.py    perfilado, motor de reglas, rechazados, métricas
│   ├── load.py             carga transaccional a Delta Lake + vistas + historial
│   ├── pipeline.py         orquestador por fases (ejecución completa sin notebooks)
│   └── utils.py            configuración, process_id, Spark, logs, Volumes, caché compatible con serverless
├── sql/
│   ├── 01_create_schema.sql          esquema, Volume y audit_process_runs
│   ├── 02_constraints.sql            restricciones CHECK de Delta
│   ├── 03_views.sql                  vistas con formato $1,520.00
│   └── 04_verification_queries.sql   consultas obligatorias (texto exacto, con LIMIT 20) + conciliación
└── tests/                          pytest (13 pruebas) + datos sintéticos sin internet

/Volumes/workspace/nyc_tlc_etl/datos/data/   (Volume: los datos)
└── raw · bronze · silver · gold · quarantine · audit · _work
```

## 2. Preparar el entorno (Databricks)

1. Cuenta de Databricks: **Free Edition** (serverless) o una cuenta con clúster clásico.
2. Subir el proyecto al Workspace: **Git folder** desde GitHub o `databricks workspace import-dir` (ver `EMPIEZA_AQUI.md`).
3. No hay que instalar Spark ni Java: el runtime de Databricks ya los trae. La primera celda de cada notebook instala `pyyaml` y `pytest`.
4. La celda 0.3 de cada notebook crea, si no existen, el esquema `workspace.nyc_tlc_etl` y el Volume `datos`.

### Diferencias con la versión de Colab

| Tema | Colab | Databricks |
|---|---|---|
| Código | Copiado desde Drive en cada notebook | En el Workspace; se importa con `sys.path` |
| Datos | Disco local + sincronización con Drive | Volume de Unity Catalog (persistente, lo leen Spark y Python) |
| Sesión Spark | Se crea con memoria y master fijos | Se reutiliza la del notebook; cada configuración se intenta y se informa |
| `cache()/persist()` | Sí | Clúster clásico: sí. Serverless: no existe → Parquet intermedio en `data/_work` |
| Conversión de tipos | `cast` con ANSI desactivado | `try_cast`: funciona aunque ANSI esté activo (serverless) |
| Escrituras desde Python | Directas | Archivos completos (un Volume no admite *append* ni escritura aleatoria): descargas, archivos dañados y logs se arman en `/tmp` y se copian |
| Archivos de Apache | `git clone` | `git clone` o, si no hay git, API de GitHub |
| Base de datos | SQL Server instalado en Colab + `.bak` | Delta Lake en Unity Catalog (sin instalación) |
| Pruebas | `pytest` en un subproceso | `pytest.main` en el mismo proceso, con la sesión del notebook |

## 3. Descargar los datos

El notebook 01 descarga todo automáticamente al Volume:

| Fuente | Destino en raw |
|---|---|
| `https://d37ci6vzurychx.cloudfront.net/trip-data/<servicio>_tripdata_<AAAA-MM>.parquet` (11 archivos de `sources.files`) | `raw/<servicio>/year=AAAA/month=MM/` |
| `https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv` | `raw/reference/` |
| `https://github.com/apache/parquet-testing` (carpeta `bad_data`) | `raw/bad_parquet/apache_parquet_testing/` |
| Generados por el pipeline a partir de yellow 2023-01 | `raw/bad_parquet/generated/` |

Si el cómputo no tiene salida a internet, los archivos se pueden subir a mano al Volume (**Catalog → Volume → Upload**) en esas
mismas rutas. El notebook detecta que ya existen (`SKIPPED_EXISTS`) y no los vuelve a descargar.

## 4. Ejecutar el pipeline

| Notebook | Lee | Escribe |
|---|---|---|
| 01 Extracción | raw, audit | raw, `audit/audit_file_inventory`, `process_context.json` (nuevo **process_id**) |
| 02 Diagnóstico y reconstrucción | raw, audit | `bronze/trips`, `quarantine/files`, `audit/schema_diagnostics` |
| 03 Transformación y validación | bronze, raw/reference | `silver/trips`, `quarantine/quality_rejected_records`, `audit/quality_metrics_summary`, `gold/*` |
| 04 Carga a base de datos | gold, quarantine, audit | Tablas Delta `workspace.nyc_tlc_etl.*`, vistas `vw_*`, `audit_process_runs` |
| 05 Reporte y conclusiones | todas | gráficos, prueba de idempotencia, pytest, cifras para el informe |

Alternativa sin notebooks (por ejemplo, como **Job** de Databricks con una tarea Python), útil para repetir todo el proceso:

```bash
python -m src.pipeline --config config/etl_config.yaml --phases 1 2 3
```

## 5. Parámetros que se deben configurar (`config/etl_config.yaml`)

| Parámetro | Para qué |
|---|---|
| `environment.data_root` | Volume donde viven los datos: `/Volumes/<catalog>/<schema>/<volume>` |
| `database.catalog / schema / volume` | dónde se crean el esquema, el Volume y las tablas Delta (deben coincidir con `data_root`) |
| `sources.files` | qué servicios y meses descargar |
| `processing.sample_fraction` | `1.0` = todos los registros; `0.1` para pruebas rápidas |
| `processing.cache_mode` | `auto` (por defecto), `persist` o `materialize` |
| `quality.*` | umbrales de las reglas (duración, velocidad, propina, tolerancias, percentil de outliers) |
| `spark.shuffle_partitions` | particiones de shuffle (se aplica si el cómputo lo permite) |
| `database.overwrite_schema` | `true` solo si cambian columnas del código y hay que recrear las tablas |
| `display.*` | formato de presentación (`en-US`: `$1,520.00`) |

## 6. Base de datos utilizada

**Delta Lake** sobre Unity Catalog (motor aceptado por el caso), consultable con Databricks SQL.

- **Tablas:** `gold_trips_clean` (particionada por `service_type/year/month`), `gold_daily_revenue`, `gold_location_performance`,
  `quality_rejected_records` (particionada por `service_type`), `quality_metrics_summary`, `audit_file_inventory`,
  más `etl_rule_catalog` y `audit_process_runs`.
- **Restricciones CHECK** (`sql/02_constraints.sql`): `total = válidos + rechazados`, viajes con distancia y total positivos, % de calidad entre 0 y 100. Una carga que las incumpla falla y la tabla queda como estaba.
- **Vistas formateadas:** `vw_revenue_by_service`, `vw_quality_metrics_formatted`, `vw_daily_revenue_formatted`, `vw_location_performance_formatted`, `vw_rejections_by_rule`.
- **Carga idempotente:** cada tabla se sobrescribe en una transacción Delta; como el pipeline recalcula las tablas completas, reejecutar da el mismo contenido. `audit_process_runs` se actualiza con `MERGE`.
- **Auditoría:** `DESCRIBE HISTORY <tabla>` lista cada carga (versión, fecha, filas escritas) y permite consultar versiones anteriores (`VERSION AS OF`).

## 7. Validar los resultados

1. **Conciliación (notebook 03, sección 9):** bronze = válidos + rechazados, silver = gold, los ingresos de gold por día y por zona coinciden con el detalle y `trip_id` no se repite. Si alguna prueba falla, el notebook 04 no carga.
2. **SQL (notebook 04 o `sql/04_verification_queries.sql` en el SQL Editor):** las 3 consultas obligatorias con su texto exacto, más Q4–Q10 de conciliación, trazabilidad e historial Delta.
3. **Idempotencia:** el notebook 04 recarga las tablas y compara los conteos; el notebook 05 reejecuta la transformación y compara las huellas de contenido.
4. **Pruebas automatizadas:** notebook 05, celda 7.1 (`pytest.main`). Incluyen pruebas con ANSI activo, como en serverless.

## 8. Formato numérico

Los montos se **guardan** como `DECIMAL` y solo se **formatean al mostrarlos** (`utils.show(..., money_cols=...)` en los notebooks y
vistas `vw_*`). Se usa `$1,520.00`, con coma para los miles y punto para los decimales, porque es el formato de origen de los datos (USD, Nueva York)
y también el que se usa para dólares en Ecuador.

## 9. Prueba sin internet (opcional, en una PC con Spark)

```bash
python tests/make_synthetic_tlc.py --root . --rows 4000     # crea data/raw/ con datos sintéticos
python -m src.pipeline --config config/etl_config.yaml --phases 1 2 3 --no-download
```
(Fuera de Databricks hay que borrar `environment.data_root` para que los datos queden en `./data`.)

## 10. Optimizaciones de rendimiento (versión 1.1)

| Dónde | Antes | Ahora | Efecto |
|---|---|---|---|
| Notebook 01, 3.2 | La carpeta de cada servicio se decodificaba completa (otra lectura de ~45 M de filas) | Se lee **una fila por archivo** con el esquema único de la carpeta | El conflicto de tipos aparece igual, ahora con el archivo exacto que lo causa |
| `prepare_for_rules` | Los percentiles de R23 se calculaban después de las ventanas de duplicados y repetían sus dos *shuffles* | Se calculan sobre los campos derivados, antes de las ventanas | Una subconsulta que solo lee 3 columnas |
| Notebook 03, 2.2–2.6 | Cada muestra de evidencia releía bronze (≈16 lecturas) | Las filas con algún problema se guardan en caché una vez (`problem_rows`) | 2 lecturas de bronze en todo el perfilado |
| Notebook 03, 4.2–4.4 | `preparado` sin caché: 4.3, 4.4 y 5.1 recalculaban las ventanas | `evaluado` se persiste en 4.2 y lo reutilizan todas las celdas; duplicados con *semi join* | Las ventanas se calculan una sola vez |
| Muestras aleatorias | `orderBy(rand())` sobre millones de filas | `sample(0.001).limit(10)` | No se recorre la tabla entera para mostrar 10 filas |
| Escritura de gold | `repartition` (shuffle de todos los viajes) | Sin `repartition`: cada archivo de silver ya pertenece a una sola partición | Un shuffle menos |
| Notebook 05, 6.1 | La prueba de idempotencia repetía también el perfilado | `phase3_silver_gold(..., profile=False)` | El perfilado no cambia silver ni gold |
| Notebook 03 en serverless | `persist()` no está permitido | `utils.materialize`: Parquet intermedio en `data/_work` y relectura (en clúster clásico, `persist`) | El DataFrame evaluado se calcula una sola vez en cualquier cómputo |
| `flag_duplicates` | Empate de `row_number()` resuelto al azar | Desempate determinístico por hash de las columnas no incluidas en `trip_id` | Dos corridas conservan siempre el mismo registro (idempotencia) |

## 11. Idempotente, auditable y escalable

- **Idempotente:** las capas se reescriben completas (`overwrite`), `trip_id` es determinístico, la carga a Delta Lake sobrescribe cada tabla en una transacción y el notebook 05 compara las huellas de contenido de dos corridas.
- **Auditable:** cada ejecución tiene un `process_id` único que llega a todas las tablas; `audit/` guarda inventario, diagnósticos, perfilado, métricas, conciliación, logs y el historial `process_runs.jsonl` / `audit_process_runs`; además, `DESCRIBE HISTORY` muestra cada versión de cada tabla Delta.
- **Escalable:** todo el procesamiento es Spark distribuido (Pandas solo para gráficos y resultados pequeños); las fuentes se agregan en `sources.files` sin tocar código; las capas están particionadas por `service_type/year/month`, así que una consulta de un mes lee solo esa carpeta; el mismo código corre en serverless o en un clúster de varios nodos sin cambios: solo cambia el cómputo elegido en Databricks.

