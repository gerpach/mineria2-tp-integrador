"""Gold -> Cassandra/AstraDB. Crea keyspace/tablas (cql/01_schema.cql), carga cada mart desde Spark con el
driver de Python (INSERT = upsert por clave natural) y ejecuta las consultas de cql/02_queries.cql."""
import logging
import re
from datetime import timedelta

from pyspark.sql import SparkSession

from ..common.config import ROOT, lake_path

log = logging.getLogger("tp.serving")
TABLE = "org_daily_usage_by_service"
COLUMNS = ["org_id", "service", "usage_date", "daily_cost_usd", "requests", "cpu_hours", "storage_gb_hours",
           "genai_tokens", "carbon_kg", "events_count", "spike_events", "cost_robust_z", "is_cost_anomaly",
           "org_name", "industry", "plan_tier", "gold_run_id"]
# Tabla Cassandra -> columnas (mismo nombre que el mart Gold). Una tabla por consulta (D7).
TABLES = {
    TABLE: COLUMNS,
    "tickets_by_severity_date": ["severity", "ticket_date", "tickets", "sla_breached", "sla_breach_rate", "avg_csat",
                                 "csat_responses", "open_tickets", "orgs_affected", "gold_run_id"],
    "revenue_by_org_month": ["org_id", "month", "subtotal_usd", "credits_usd", "taxes_usd", "net_revenue_usd",
                             "total_billed_usd", "invoices", "currencies", "avg_fx_to_usd", "flag_credits_null",
                             "flag_negative_subtotal", "gold_run_id"],
    "genai_tokens_by_org_date": ["org_id", "usage_date", "genai_tokens", "genai_cost_usd", "genai_requests",
                                 "cost_per_1k_tokens_usd", "org_name", "gold_run_id"],
    "cost_anomaly_mart": ["org_id", "usage_date", "service", "daily_cost_usd", "cost_median_org_service",
                          "cost_robust_z", "cost_vs_median", "direction", "spike_events", "events_count", "org_name",
                          "industry", "plan_tier", "gold_run_id"],
}
INT_COLS = {"tickets", "sla_breached", "csat_responses", "open_tickets", "orgs_affected", "invoices", "events_count",
            "spike_events"}
QUERY_NAMES = [
    "Consulta 1: costos y requests diarios por org y servicio en un rango",
    "Consulta 2: Top-N servicios por costo, últimos 14 días",
    "Consulta 3: tickets críticos y tasa de SLA breach por día, últimos 30 días",
    "Consulta 4: revenue mensual con créditos e impuestos, en USD",
    "Consulta 5: tokens GenAI y costo estimado por día",
    "Consulta 6 (apoyo): anomalías de costo de la organización",
]


def connect(cfg: dict):
    from cassandra.cluster import Cluster
    c = cfg["cassandra"]
    if c["mode"] == "astra":
        from cassandra.auth import PlainTextAuthProvider
        # Autenticación: token de aplicación (AstraCS:...) o el par client_id / client_secret.
        if c.get("token"):
            user, password = "token", c["token"]
        else:
            user, password = c["client_id"], c["client_secret"]
        if not (c["secure_connect_bundle"] and user and password):
            raise RuntimeError("Modo astra: definir ASTRA_BUNDLE_PATH y ASTRA_TOKEN "
                               "(o ASTRA_CLIENT_ID + ASTRA_CLIENT_SECRET) en el entorno o en .env")
        cluster = Cluster(cloud={"secure_connect_bundle": c["secure_connect_bundle"]},
                          auth_provider=PlainTextAuthProvider(user, password), protocol_version=4)
    else:
        cluster = Cluster(c["hosts"], port=int(c["port"]))
    return cluster, cluster.connect()


def cql_statements(file_name: str) -> list[str]:
    text = (ROOT / "cql" / file_name).read_text(encoding="utf-8")
    text = "\n".join(l for l in text.splitlines() if not l.strip().startswith("--"))
    return [s.strip() for s in text.split(";") if s.strip()]


def ensure_schema(session, cfg: dict):
    ks = cfg["cassandra"]["keyspace"]
    for stmt in cql_statements("01_schema.cql"):
        if stmt.upper().startswith("CREATE KEYSPACE") and cfg["cassandra"]["mode"] == "astra":
            continue
        session.execute(stmt.replace("cloud_analytics", ks))


def count_rows(session, ks: str, table: str = TABLE) -> int:
    return session.execute(f"SELECT COUNT(*) FROM {ks}.{table}").one()[0]


def load(spark: SparkSession, session, cfg: dict, table: str = TABLE) -> int:
    from cassandra.concurrent import execute_concurrent_with_args
    ks, cols = cfg["cassandra"]["keyspace"], TABLES[table]
    insert = session.prepare(f"INSERT INTO {ks}.{table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})")
    gold = spark.read.parquet(lake_path(cfg, "gold", table)).select(*cols)
    batch, n = [], 0
    for row in gold.toLocalIterator():
        batch.append(tuple(int(v) if (c in INT_COLS and v is not None) else v for c, v in zip(cols, row)))
        if len(batch) == 500:
            n += _flush(session, insert, batch, execute_concurrent_with_args)
            batch = []
    if batch:
        n += _flush(session, insert, batch, execute_concurrent_with_args)
    return n


def _flush(session, insert, batch, execute_concurrent_with_args) -> int:
    results = execute_concurrent_with_args(session, insert, batch, concurrency=50, raise_on_first_error=False)
    errors = [r.result_or_exc for r in results if not r.success]
    if errors:
        raise RuntimeError(f"{len(errors)} inserts fallaron; primero: {errors[0]}")
    return len(batch)


def query_params(spark: SparkSession, cfg: dict) -> list[dict]:
    """Parámetros de demo, derivados de los datos (no hardcodeados): la organización con mayor costo en los
    últimos 14 días que además usa GenAI y tiene anomalías; su servicio principal; y las ventanas de fechas."""
    from pyspark.sql import functions as F
    gold = spark.read.parquet(lake_path(cfg, "gold", TABLE))
    last_day = gold.agg(F.max("usage_date")).first()[0]
    recent = gold.where(F.col("usage_date") > F.date_sub(F.lit(last_day), 14))
    genai_orgs = spark.read.parquet(lake_path(cfg, "gold", "genai_tokens_by_org_date")).where("genai_tokens > 0") \
        .select("org_id").distinct()
    anom_orgs = spark.read.parquet(lake_path(cfg, "gold", "cost_anomaly_mart")).select("org_id").distinct()
    by_org = recent.groupBy("org_id").agg(F.sum("daily_cost_usd").alias("c"))
    pick = by_org.join(genai_orgs, "org_id").join(anom_orgs, "org_id").orderBy(F.desc("c")).first() \
        or by_org.orderBy(F.desc("c")).first()
    org = pick["org_id"]
    service = recent.where(F.col("org_id") == org).groupBy("service").agg(F.sum("daily_cost_usd").alias("c")) \
        .orderBy(F.desc("c")).first()["service"]
    last_ticket = spark.read.parquet(lake_path(cfg, "gold", "tickets_by_severity_date")) \
        .agg(F.max("ticket_date")).first()[0]
    return [
        {"org_id": org, "service": service, "date_from": last_day - timedelta(days=6), "date_to": last_day},
        {"org_id": org, "date_from": last_day - timedelta(days=13), "date_to": last_day},
        {"severity": "critical", "date_from": last_ticket - timedelta(days=29), "date_to": last_ticket},
        {"org_id": org},
        {"org_id": org, "date_from": last_day - timedelta(days=13), "date_to": last_day},
        {"org_id": org},
    ]


def run_queries(session, cfg: dict, params: list[dict]) -> list[dict]:
    ks = cfg["cassandra"]["keyspace"]
    stmts = [s.replace("cloud_analytics", ks) for s in cql_statements("02_queries.cql")]
    out = []
    for name, cql, p in zip(QUERY_NAMES, stmts, params):
        rows = [r._asdict() for r in session.execute(_to_positional(cql, p), list(p.values()))]
        if "cost_14d_usd" in cql:
            rows.sort(key=lambda r: r["cost_14d_usd"] or 0, reverse=True)
        out.append({"name": name, "cql": cql, "params": p, "rows": rows})
        log.info("%s -> %d filas", name, len(rows))
    return out


def _to_positional(cql: str, params: dict) -> str:
    for k in params:
        cql = re.sub(rf":{k}\b", "%s", cql)
    return cql


def run(spark: SparkSession, cfg: dict, run_id: str) -> dict:
    cluster, session = connect(cfg)
    try:
        ensure_schema(session, cfg)
        ks = cfg["cassandra"]["keyspace"]
        tables = {}
        for table in TABLES:
            before = count_rows(session, ks, table)
            loaded = load(spark, session, cfg, table)
            after = count_rows(session, ks, table)
            tables[table] = {"rows_before": before, "rows_loaded": loaded, "rows_after": after}
            log.info("cassandra %s.%s: antes=%d cargadas=%d después=%d", ks, table, before, loaded, after)
        queries = run_queries(session, cfg, query_params(spark, cfg))
        return {"keyspace": ks, "tables": tables,
                "rows_before": sum(t["rows_before"] for t in tables.values()),
                "rows_loaded": sum(t["rows_loaded"] for t in tables.values()),
                "rows_after": sum(t["rows_after"] for t in tables.values()), "queries": queries}
    finally:
        cluster.shutdown()
