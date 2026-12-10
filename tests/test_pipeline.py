"""
test_pipeline.py - Pruebas automatizadas (pytest) de las piezas críticas del pipeline.
Ejecutar desde la raíz del proyecto:  python -m pytest -v tests/test_pipeline.py
"""
import os
import sys
from datetime import datetime
from decimal import Decimal

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from src import utils, schema_recovery, quality_rules, transformations   # noqa: E402


@pytest.fixture(scope="session")
def cfg():
    return utils.load_config(os.path.join(ROOT, "config", "etl_config.yaml"))


@pytest.fixture(scope="session")
def spark(cfg):
    from pyspark.sql import SparkSession
    if utils.on_databricks():                     # dentro de Databricks se usa la sesión del notebook
        s = SparkSession.builder.getOrCreate()
        utils.try_conf(s, "spark.sql.session.timeZone", "UTC")
    else:
        s = (SparkSession.builder.master("local[1]").appName("tests")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.ansi.enabled", "false")
             .config("spark.ui.enabled", "false").getOrCreate())
    yield s


# ---------------------------------------------------------------------------
# 1. Homologación de nombres
# ---------------------------------------------------------------------------
def test_normalizacion_de_nombres():
    # Airport_fee y airport_fee son el mismo concepto
    assert schema_recovery.norm("Airport_fee") == schema_recovery.norm("airport_fee")
    assert schema_recovery.norm("TPEP_Pickup_DateTime") == schema_recovery.norm("tpep_pickup_datetime")


def test_comparacion_de_esquema_detecta_diferencias(cfg):
    expected, _ = schema_recovery.load_contracts(cfg)
    actual = [("VendorID", "double"), ("tpep_pickup_datetime", "timestamp_ntz"), ("tpep_dropoff_datetime", "timestamp_ntz"),
              ("airport_fee", "double"), ("columna_extra", "string")]
    cmp = schema_recovery.compare_schema(actual, expected["yellow"])
    assert any(m["column"] == "total_amount" for m in cmp["missing"])          # faltante
    assert any(t["column"] == "VendorID" for t in cmp["type_mismatch"])        # tipo distinto
    assert {"actual": "airport_fee", "expected": "Airport_fee"} in cmp["renamed"]  # nombre equivalente
    assert "columna_extra" in cmp["extra"]                                      # no documentada


# ---------------------------------------------------------------------------
# 2. Conversión de tipos con evidencia del error
# ---------------------------------------------------------------------------
def test_cast_error_conserva_valor_original(cfg, spark):
    _, canonical = schema_recovery.load_contracts(cfg)
    df = spark.createDataFrame([("12.50", "$1,250.50"), ("N/A", "10.00"), ("", "5.00")], ["fare_amount", "total_amount"])
    mapping = {c["name"]: None for c in canonical["columns"] if c["kind"] == "mapped"}
    mapping.update({"fare_amount": "fare_amount", "total_amount": "total_amount"})
    meta = {"partition_year": 2023, "partition_month": 1, "relative_path": "x.parquet", "source_priority": 1}
    out = schema_recovery.to_canonical(df, "yellow", mapping, {"fare_amount": "string", "total_amount": "string"},
                                       meta, canonical, "P_TEST").collect()
    assert out[0]["total_amount"] == Decimal("1250.50")                       # formato en-US convertido
    assert out[1]["fare_amount"] is None and out[1]["_cast_errors"] == ["fare_amount=N/A"]   # error trazado
    assert out[2]["fare_amount"] is None and out[2]["_cast_errors"] == []      # vacío = ausencia, no error


def test_cast_sin_error_con_ansi_activo(cfg, spark):
    # Serverless trae ANSI activo: un cast normal de 'N/A' detendría el proceso; try_cast lo deja en NULL + evidencia
    previous = spark.conf.get("spark.sql.ansi.enabled")
    if not utils.try_conf(spark, "spark.sql.ansi.enabled", "true"):
        pytest.skip("El entorno no permite cambiar spark.sql.ansi.enabled")
    try:
        _, canonical = schema_recovery.load_contracts(cfg)
        df = spark.createDataFrame([("N/A", "99999999999999.99"), ("7.25", "$1,250.50")], ["fare_amount", "total_amount"])
        mapping = {c["name"]: None for c in canonical["columns"] if c["kind"] == "mapped"}
        mapping.update({"fare_amount": "fare_amount", "total_amount": "total_amount"})
        meta = {"partition_year": 2023, "partition_month": 1, "relative_path": "x.parquet", "source_priority": 1}
        out = schema_recovery.to_canonical(df, "yellow", mapping, {"fare_amount": "string", "total_amount": "string"},
                                           meta, canonical, "P_TEST").collect()
        assert out[0]["fare_amount"] is None and "fare_amount=N/A" in out[0]["_cast_errors"]
        assert out[0]["total_amount"] is None                                   # no cabe en decimal(12,2)
        assert out[1]["fare_amount"] == Decimal("7.25") and out[1]["total_amount"] == Decimal("1250.50")
    finally:
        utils.try_conf(spark, "spark.sql.ansi.enabled", previous)


def test_reglas_y_rechazos_con_ansi_activo(cfg, spark):
    # Evaluación de reglas + tabla de rechazos (etapa por regla) sin errores de aritmética ni de mapas con ANSI
    previous = spark.conf.get("spark.sql.ansi.enabled")
    if not utils.try_conf(spark, "spark.sql.ansi.enabled", "true"):
        pytest.skip("El entorno no permite cambiar spark.sql.ansi.enabled")
    try:
        rows = [_trip(spark, vendor_id="ok"), _trip(spark, trip_distance=0.0, vendor_id="dist0"),
                _trip(spark, fare_amount=Decimal("-5.00"), vendor_id="neg"),
                _trip(spark, dropoff_datetime=datetime(2023, 1, 10, 8, 0), vendor_id="dur0")]
        ev = _evaluate(cfg, spark, rows)
        _, rules = quality_rules.load_rules(cfg)
        rej = quality_rules.rejected_records(ev, quality_rules.rules_dataframe(spark, rules), "P_TEST").collect()
        assert {r["rejection_stage"] for r in rej} == {"SILVER_QUALITY_RULES"}
        assert len(quality_rules.metrics_summary(ev, "P_TEST").collect()) == 1
        assert transformations.content_fingerprint(ev.select("trip_id", "total_amount"))["rows"] == 4
    finally:
        utils.try_conf(spark, "spark.sql.ansi.enabled", previous)


# ---------------------------------------------------------------------------
# 3. Reglas de calidad
# ---------------------------------------------------------------------------
def _trip(spark, **over):
    base = dict(service_type="yellow", vendor_id="1", pickup_datetime=datetime(2023, 1, 10, 8, 0),
                dropoff_datetime=datetime(2023, 1, 10, 8, 30), passenger_count=1, trip_distance=5.0,
                pickup_location_id=100, dropoff_location_id=200, ratecode_id=1, payment_type=1,
                fare_amount=Decimal("20.00"), extra_amount=Decimal("0.00"), mta_tax=Decimal("0.50"),
                tip_amount=Decimal("4.00"), tolls_amount=Decimal("0.00"), improvement_surcharge=Decimal("1.00"),
                congestion_surcharge=Decimal("2.50"), airport_fee=Decimal("0.00"), sales_tax=None, black_car_fund=None,
                total_amount=Decimal("28.00"), year=2023, month=1, source_file="f.parquet", source_priority=1,
                _cast_errors=[])
    base.update(over)
    return base


def _evaluate(cfg, spark, rows):
    from pyspark.sql import types as T
    schema = ("service_type string, vendor_id string, pickup_datetime timestamp, dropoff_datetime timestamp, "
              "passenger_count int, trip_distance double, pickup_location_id int, dropoff_location_id int, ratecode_id int, "
              "payment_type int, fare_amount decimal(12,2), extra_amount decimal(12,2), mta_tax decimal(12,2), "
              "tip_amount decimal(12,2), tolls_amount decimal(12,2), improvement_surcharge decimal(12,2), "
              "congestion_surcharge decimal(12,2), airport_fee decimal(12,2), sales_tax decimal(12,2), "
              "black_car_fund decimal(12,2), total_amount decimal(12,2), year int, month int, source_file string, "
              "source_priority int, _cast_errors array<string>")
    df = spark.createDataFrame(rows, schema)
    zones = spark.createDataFrame([(i, "B", "Z", "S") for i in range(1, 266)], "LocationID int, Borough string, Zone string, service_zone string")
    prepared, _ = transformations.prepare_for_rules(df, zones, cfg)
    _, rules = quality_rules.load_rules(cfg)
    return quality_rules.evaluate_rules(prepared, rules)


def test_problem_rows_conserva_solo_filas_con_problema(cfg, spark):
    # La caché del perfilado debe contener las filas con algún problema y ninguna fila sana
    rows = [_trip(spark, vendor_id="ok"), _trip(spark, trip_distance=0.0, vendor_id="dist0"),
            _trip(spark, pickup_location_id=999, vendor_id="zona")]
    df = _evaluate(cfg, spark, rows)
    got = {r["vendor_id"] for r in quality_rules.problem_rows(df).select("vendor_id").collect()}
    assert got == {"dist0", "zona"}


def test_viaje_correcto_es_valido(cfg, spark):
    r = _evaluate(cfg, spark, [_trip(spark)]).collect()[0]
    assert r["quality_status"] == "VALID", r["failed_rule_ids"]


def test_reglas_criticas_rechazan(cfg, spark):
    rows = [_trip(spark, fare_amount=Decimal("-5.00"), vendor_id="neg"),               # R11
            _trip(spark, trip_distance=0.0, vendor_id="dist0"),                        # R09
            _trip(spark, pickup_location_id=999, vendor_id="zona"),                     # R14
            _trip(spark, pickup_datetime=datetime(2008, 12, 31, 23, 0),
                  dropoff_datetime=datetime(2008, 12, 31, 23, 20), vendor_id="part"),   # R08
            _trip(spark, pickup_location_id=None, vendor_id="nulo")]                    # R02
    res = {r["vendor_id"]: r for r in _evaluate(cfg, spark, rows).collect()}
    assert "R11" in res["neg"]["failed_rule_ids"]
    assert "R09" in res["dist0"]["failed_rule_ids"]
    assert "R14" in res["zona"]["failed_rule_ids"]
    assert "R08" in res["part"]["failed_rule_ids"]
    assert "R02" in res["nulo"]["failed_rule_ids"]
    assert all(r["quality_status"] == "REJECTED" for r in res.values())


def test_duplicado_tecnico_conserva_archivo_oficial(cfg, spark):
    rows = [_trip(spark, source_file="b_sintetico.parquet", source_priority=2),
            _trip(spark, source_file="a_oficial.parquet", source_priority=1)]
    res = {r["source_file"]: r for r in _evaluate(cfg, spark, rows).collect()}
    assert res["a_oficial.parquet"]["quality_status"] == "VALID"
    assert "R15" in res["b_sintetico.parquet"]["failed_rule_ids"]


def test_advertencia_no_rechaza(cfg, spark):
    r = _evaluate(cfg, spark, [_trip(spark, tip_amount=Decimal("30.00"), total_amount=Decimal("54.00"))]).collect()[0]
    assert r["quality_status"] == "VALID_WITH_WARNINGS" and "R18" in r["failed_rule_ids"] and r["is_suspicious_trip"]


def test_trip_id_deterministico(cfg, spark):
    a = _evaluate(cfg, spark, [_trip(spark)]).collect()[0]["trip_id"]
    b = _evaluate(cfg, spark, [_trip(spark)]).collect()[0]["trip_id"]
    assert a == b and len(a) == 64


# ---------------------------------------------------------------------------
# 4. Hallazgos con datos reales (yellow 2023-01)
# ---------------------------------------------------------------------------
def test_r19_acepta_recargos_dentro_de_extra(cfg, spark):
    # Proveedor 1: extra = 3.50 incluye la congestión de 2.50 que también aparece en su columna
    r = _evaluate(cfg, spark, [_trip(spark, fare_amount=Decimal("8.60"), extra_amount=Decimal("3.50"), mta_tax=Decimal("0.50"),
                                     tip_amount=Decimal("0.00"), improvement_surcharge=Decimal("1.00"),
                                     congestion_surcharge=Decimal("2.50"), total_amount=Decimal("13.60"))]).collect()[0]
    assert "R19" not in r["failed_rule_ids"]


def test_r25_rechaza_viaje_revertido(cfg, spark):
    rows = [_trip(spark, payment_type=4, vendor_id="2", fare_amount=Decimal("7.20"), tip_amount=Decimal("0.00"),
                  total_amount=Decimal("12.20")),
            _trip(spark, payment_type=4, vendor_id="2", fare_amount=Decimal("-7.20"), tip_amount=Decimal("0.00"),
                  extra_amount=Decimal("0.00"), mta_tax=Decimal("-0.50"), improvement_surcharge=Decimal("-1.00"),
                  congestion_surcharge=Decimal("-2.50"), total_amount=Decimal("-12.20"))]
    res = {float(r["total_amount"]): r for r in _evaluate(cfg, spark, rows).collect()}
    assert "R25" in res[12.20]["failed_rule_ids"] and res[12.20]["quality_status"] == "REJECTED"
    assert "R11" in res[-12.20]["failed_rule_ids"]
