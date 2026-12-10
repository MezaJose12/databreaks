# EMPIEZA AQUÍ – Guía paso a paso (versión Databricks)

En resumen: se sube el proyecto al Workspace de Databricks, se abren los 5 notebooks en orden (01 → 05) y se ejecutan.
Los datos se guardan solos en un **Volume** de Unity Catalog y las tablas finales en **Delta Lake**.
`src/`, `metadata/` y `sql/` los usan los notebooks por dentro: **no hace falta abrirlos ni editarlos**.

> Esta es la versión para Databricks. La versión para Google Colab está en la carpeta `etl_spark_parquet_advanced` (sin cambios).

---

## 1. Qué hay en la carpeta

| Carpeta / archivo | ¿Lo tocan? | Para qué |
|---|---|---|
| `notebooks/` | **Sí** | Los 5 notebooks que se ejecutan y se presentan |
| `config/etl_config.yaml` | A veces | Catálogo/esquema/Volume, porcentaje de muestra, umbrales |
| `EMPIEZA_AQUI.md` | Leer | Esta guía |
| `README.md` | Leer | Documentación técnica que pide el caso |
| `src/` | No | El código del pipeline (lo importan los notebooks) |
| `metadata/` | No (salvo ajustar reglas) | Esquemas esperados, esquema canónico y las 25 reglas de calidad |
| `sql/` | No | Scripts de Databricks SQL (los ejecuta el notebook 04) |
| `tests/` | No | Pruebas automáticas (las ejecuta el notebook 05) |

Los datos **no** quedan en `data/` de esta carpeta: quedan en el Volume `/Volumes/workspace/nyc_tlc_etl/datos/data/`
con la misma estructura (raw, bronze, silver, gold, quarantine, audit).

## 2. Cuenta de Databricks

Sirve la **Databricks Free Edition** (gratuita, con correo): https://www.databricks.com/learn/free-edition
También sirve una cuenta con clúster clásico (de la universidad o de prueba).

- En Free Edition el catálogo se llama `workspace` y el cómputo es **serverless**: no hay que crear clúster.
- Si su cuenta usa otro catálogo, cambien `database.catalog` **y** `environment.data_root` en `config/etl_config.yaml`
  (por ejemplo `catalog: mi_catalogo` y `data_root: /Volumes/mi_catalogo/nyc_tlc_etl/datos`).

## 3. Subir el proyecto al Workspace (una sola vez)

**Opción A – desde GitHub (recomendada):**
1. Suban la carpeta `etl_spark_parquet_advanced_databricks` a un repositorio de GitHub (el `.gitignore` ya excluye los datos).
2. En Databricks: **Workspace → Create → Git folder** → peguen la URL del repositorio → **Create Git folder**.
   (Si el repositorio es privado: **Settings → Linked accounts → GitHub** primero.)

**Opción B – sin GitHub (Databricks CLI):**
```bash
databricks auth login --host https://<su-workspace>.cloud.databricks.com
databricks workspace import-dir etl_spark_parquet_advanced_databricks /Users/<su-correo>/etl_spark_parquet_advanced_databricks
```

Comprueben que en el Workspace queden `config/`, `metadata/`, `notebooks/`, `sql/`, `src/` y `tests/` dentro de la misma carpeta.

## 4. Abrir y ejecutar un notebook

1. En el Workspace, abran `notebooks/01_extraccion.ipynb`.
2. Arriba a la derecha elijan el cómputo: **Serverless** (Free Edition) o su clúster.
3. **Run all**, o celda por celda con Shift + Enter (recomendado la primera vez).
4. La primera celda (`%pip install`) instala `pyyaml` y `pytest`; la celda 0.3 crea el esquema y el Volume si no existen
   y muestra qué optimizaciones de Spark permitió el entorno.

## 5. Primera vez: prueba rápida con el 10 % de los datos

Con todos los archivos son unos 45 millones de viajes y el cómputo de Free Edition es limitado. Primero prueben con una muestra:

1. Abran `config/etl_config.yaml` en el Workspace (se edita directamente en el navegador).
2. Cambien `sample_fraction: 1.0` por `sample_fraction: 0.1` y guarden.
3. Ejecuten los notebooks 01 → 05.
4. Cuando todo funcione, vuelvan a `1.0` y repitan desde el 02 (el 01 no vuelve a descargar: `SKIPPED_EXISTS`).

`processing.full_scan_diagnostics` debe quedar en `true`: sin él, el archivo con un row group dañado pasa como legible y el notebook 02 falla.

## 6. Orden de ejecución y qué mirar en cada notebook

| # | Notebook | Qué revisar / qué capturar para el informe |
|---|---|---|
| 01 | `01_extraccion` | **0.3** configuraciones aplicadas · **4.2** inventario · **4.3** archivos con problema y su error · **3.2** qué archivo de yellow choca por tipos distintos |
| 02 | `02_diagnostico_reconstruccion` | **2.2** diferencias de esquema · **4.2** categoría de cada archivo · **4.3** hallazgos · **5.3** NULL controlado · **5.6** conciliación |
| 03 | `03_transformacion_validacion` | **2.1–2.7** perfilado con filas reales · **3.1** reglas · **4.3** viajes revertidos · **6.3** un rechazo por regla · **7.1** métricas · **9.1** conciliación (todo ✅) |
| 04 | `04_carga_base_datos` | **3.1** carga y versión Delta · **4.1–4.3** las 3 consultas obligatorias · **5.x** formato $1,520.00 · **7.1** recarga sin duplicar · **7.2** historial Delta |
| 05 | `05_reporte_calidad_conclusiones` | Gráficos · **6.1** idempotencia · **7.1** pytest · **8.1** cifras para el informe |

Anoten cuánto tarda cada notebook en su cuenta: depende mucho del cómputo (Free Edition vs. clúster).

## 7. Si algo falla

| Mensaje | Causa | Solución |
|---|---|---|
| `No se encontró config/etl_config.yaml` | El notebook se movió fuera de `notebooks/` | Ábranlo desde la carpeta `notebooks/` del proyecto |
| `No existe process_context.json: ejecute primero el notebook 01` | Empezaron por otro notebook | Ejecuten el 01 |
| `PERMISSION_DENIED` / `CATALOG ... does not exist` al crear el esquema | El catálogo no se llama `workspace` o no tienen permiso | Cambien `database.catalog` y `environment.data_root` (sección 2) |
| La celda 1.1 muestra `FAILED` en las descargas | Corte de red, o el cómputo no tiene salida a esa web | Vuelvan a ejecutarla. Si sigue fallando, descarguen los archivos en su PC desde la página de NYC TLC y súbanlos al Volume (**Catalog → workspace → nyc_tlc_etl → datos → Upload**) en `data/raw/<servicio>/year=AAAA/month=MM/` con el nombre oficial |
| `Apache Parquet Testing -> FAILED` | Sin acceso a GitHub | Descarguen la carpeta `bad_data` de github.com/apache/parquet-testing y súbanla a `data/raw/bad_parquet/apache_parquet_testing/` |
| `Se necesita el archivo base ... yellow_tripdata_2023-01` | Falló la descarga de yellow 2023-01 | Ver la fila anterior |
| La sesión se reinicia o se corta por tiempo | Límite del cómputo gratuito | `sample_fraction: 0.5` (y anótenlo en el informe como decisión) |
| `La conciliación falló` (notebook 03, 9.1) | Algo no cuadra entre capas | No carguen; revisen la salida de esa celda |
| `DELTA_FAILED_TO_MERGE_FIELDS` / schema mismatch en el 04 | Cambiaron columnas en el código | `database.overwrite_schema: true` una vez, o borren la tabla (`DROP TABLE`) |

## 8. Sobre los archivos

- El caso pide **`fhvhv_tripdata`** (Uber/Lyft, "High Volume"). **No usen `fhv_tripdata`**: es otro dataset, sin tarifas. Si queda en raw, el pipeline lo manda a cuarentena con ese motivo.
- `data/raw/bad_parquet/generated/` lo crea el pipeline: son los archivos dañados de prueba. Se recuperan aparte (`bronze/_synthetic_tests`) y no se mezclan con los datos reales.
- `data/_work/` guarda resultados intermedios cuando el cómputo es serverless (no permite `cache()`); se borra solo al terminar.

## 9. Qué copiar al informe técnico

1. **Notebook 05, celda 8.1:** el JSON con todas las cifras (archivos, registros, % de rechazo, ingreso).
2. **Capturas:** inventario (01·4.3), categorías (02·4.2), perfilado (03·2.1), un rechazo por regla (03·6.3), conciliación (03·9.1),
   las 3 consultas SQL (04·4.x), historial Delta (04·7.2), idempotencia (05·6.1).
3. **Reflexión personal:** un párrafo por integrante.
