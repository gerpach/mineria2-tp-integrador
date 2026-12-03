"""Gold -> AstraDB por la Data API (HTTPS 443). Alternativa al driver CQL (serving.py) para redes que
bloquean el puerto CQL de Astra (29042), como el entorno de nube donde se generó la evidencia (D19).
Crea las mismas tablas que cql/01_schema.cql (createTable con la misma PK), carga desde Spark en lotes
de 100 con insertMany (upsert por PK) y resuelve las consultas con find.

Uso: python -m src.jobs.serving_astra_api    (requiere ASTRA_TOKEN, ASTRA_DB_ID, ASTRA_REGION en .env)
"""
import json
import logging
import os
import sys
import urllib.request
from collections import defaultdict


from ..common.config import lake_path, load_config
from ..common.evidence import EVIDENCE_DIR, md_table
from ..common.logs import new_run_id, setup_logging
from ..common.spark import get_spark
from .serving import INT_COLS, TABLE, TABLES, query_params

log = logging.getLogger("tp.serving_astra_api")
TYPES = {"org_id": "text", "service": "text", "usage_date": "date", "daily_cost_usd": "double", "requests": "double",
         "cpu_hours": "double", "storage_gb_hours": "double", "genai_tokens": "bigint", "carbon_kg": "double",
         "events_count": "int", "spike_events": "int", "cost_robust_z": "double", "is_cost_anomaly": "boolean",
         "org_name": "text", "industry": "text", "plan_tier": "text", "gold_run_id": "text"}
SERVICES = ["analytics", "compute", "database", "genai", "networking", "storage"]


class DataAPI:
    def __init__(self, db_id: str, region: str, keyspace: str, token: str):
        self.base = f"https://{db_id}-{region}.apps.astra.datastax.com/api/json/v1/{keyspace}"
        self.token = token

    def call(self, payload: dict, table: str | None = None) -> dict:
        url = f"{self.base}/{table}" if table else self.base
        req = urllib.request.Request(url, data=json.dumps(payload, default=str).encode(), method="POST",
                                     headers={"Token": self.token, "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=60) as r:
            body = json.loads(r.read())
        if body.get("errors"):
            raise RuntimeError(f"Data API: {body['errors'][0].get('message', body['errors'])[:300]}")
        return body

    def find_all(self, table: str, filt: dict, projection: dict | None = None) -> list[dict]:
        rows, state = [], None
        while True:
            opts = {"pageState": state} if state else {}
            body = self.call({"find": {"filter": filt, "projection": projection or {}, "options": opts}}, table)
            rows += body["data"]["documents"]
            state = body["data"].get("nextPageState")
            if not state:
                return rows


# Misma clave primaria que cql/01_schema.cql (partición, orden de clustering).
PRIMARY_KEYS = {
    TABLE: {"partitionBy": ["org_id", "service"], "partitionSort": {"usage_date": -1}},
    "tickets_by_severity_date": {"partitionBy": ["severity"], "partitionSort": {"ticket_date": -1}},
    "revenue_by_org_month": {"partitionBy": ["org_id"], "partitionSort": {"month": -1}},
    "genai_tokens_by_org_date": {"partitionBy": ["org_id"], "partitionSort": {"usage_date": -1}},
    "cost_anomaly_mart": {"partitionBy": ["org_id"], "partitionSort": {"usage_date": -1, "service": 1}},
}
SPARK_TO_CQL = {"string": "text", "date": "date", "double": "double", "bigint": "bigint", "int": "int",
                "boolean": "boolean"}


def column_types(spark, cfg: dict, table: str) -> dict:
    if table == TABLE:
        return TYPES
    schema = dict(spark.read.parquet(lake_path(cfg, "gold", table)).dtypes)
    return {c: ("int" if c in INT_COLS else SPARK_TO_CQL[schema[c]]) for c in TABLES[table]}


def create_table(api: DataAPI, table: str = TABLE, columns: dict | None = None):
    api.call({"createTable": {"name": table, "definition": {
        "columns": columns or TYPES, "primaryKey": PRIMARY_KEYS[table]},
        "options": {"ifNotExists": True}}})


def _doc(row: dict) -> dict:
    return {k: (v.isoformat() if hasattr(v, "isoformat") else int(v) if (k in INT_COLS and v is not None) else v)
            for k, v in row.items()}


def load(spark, api: DataAPI, cfg: dict, table: str = TABLE) -> int:
    gold = spark.read.parquet(lake_path(cfg, "gold", table)).select(*TABLES[table])
    batch, n = [], 0
    for row in gold.toLocalIterator():
        batch.append(_doc(row.asDict()))
        if len(batch) == 100:
            api.call({"insertMany": {"documents": batch, "options": {"ordered": False}}}, table)
            n, batch = n + len(batch), []
    if batch:
        api.call({"insertMany": {"documents": batch, "options": {"ordered": False}}}, table)
        n += len(batch)
    return n


def count_rows(api: DataAPI, table: str = TABLE) -> int:
    first = TABLES[table][0]
    return len(api.find_all(table, {}, {first: 1}))


def main() -> int:
    run_id = new_run_id() + "_astra"
    setup_logging(run_id)
    cfg = load_config()
    token, db_id = os.getenv("ASTRA_TOKEN"), os.getenv("ASTRA_DB_ID")
    region = os.getenv("ASTRA_REGION", "us-east-2")
    if not (token and db_id):
        log.error("Definir ASTRA_TOKEN y ASTRA_DB_ID (en .env, nunca en el repo)")
        return 1
    api = DataAPI(db_id, region, cfg["cassandra"]["keyspace"], token)
    spark = get_spark("tp-serving-astra")
    loads = []
    for table in TABLES:
        create_table(api, table, column_types(spark, cfg, table))
        b = count_rows(api, table)
        n = load(spark, api, cfg, table)
        a = count_rows(api, table)
        loads.append({"tabla": table, "antes": b, "cargadas": n, "después": a})
        log.info("astra %s.%s: antes=%d cargadas=%d después=%d", cfg["cassandra"]["keyspace"], table, b, n, a)

    p = query_params(spark, cfg)          # mismos parámetros que serving.py (org de demo derivada de los datos)
    top = {"org_id": p[0]["org_id"], "service": p[0]["service"]}
    last_day = p[0]["date_to"]
    d1, d2 = p[0]["date_from"].isoformat(), p[1]["date_from"].isoformat()
    q1 = api.find_all(TABLE, {"org_id": top["org_id"], "service": top["service"],
                              "usage_date": {"$gte": d1, "$lte": last_day.isoformat()}},
                      {"usage_date": 1, "daily_cost_usd": 1, "requests": 1, "cpu_hours": 1, "storage_gb_hours": 1,
                       "is_cost_anomaly": 1})
    agg = defaultdict(lambda: {"cost_14d_usd": 0.0, "requests_14d": 0.0})
    for s in SERVICES:   # una lectura por partición (org_id, service), igual que el IN de la consulta CQL
        for r in api.find_all(TABLE, {"org_id": top["org_id"], "service": s,
                                      "usage_date": {"$gte": d2, "$lte": last_day.isoformat()}},
                              {"daily_cost_usd": 1, "requests": 1}):
            agg[s]["cost_14d_usd"] += r.get("daily_cost_usd") or 0
            agg[s]["requests_14d"] += r.get("requests") or 0
    agg = {s: v for s, v in agg.items() if v["cost_14d_usd"] or v["requests_14d"]}
    q2 = sorted(({"service": s, "cost_14d_usd": round(v["cost_14d_usd"], 4), "requests_14d": v["requests_14d"]}
                 for s, v in agg.items()), key=lambda r: r["cost_14d_usd"], reverse=True)
    q1 = sorted(({k: r.get(k) for k in ("usage_date", "daily_cost_usd", "requests", "cpu_hours", "storage_gb_hours",
                                         "is_cost_anomaly")} for r in q1), key=lambda r: r["usage_date"], reverse=True)
    q3 = sorted(api.find_all("tickets_by_severity_date", {"severity": "critical", "ticket_date": {
        "$gte": p[2]["date_from"].isoformat(), "$lte": p[2]["date_to"].isoformat()}},
        {k: 1 for k in ("ticket_date", "tickets", "sla_breached", "sla_breach_rate", "avg_csat", "orgs_affected")}),
        key=lambda r: r["ticket_date"], reverse=True)
    q4 = sorted(api.find_all("revenue_by_org_month", {"org_id": top["org_id"]},
                             {k: 1 for k in ("month", "subtotal_usd", "credits_usd", "taxes_usd", "net_revenue_usd",
                                             "total_billed_usd", "currencies")}),
                key=lambda r: r["month"], reverse=True)
    q5 = sorted(api.find_all("genai_tokens_by_org_date", {"org_id": top["org_id"], "usage_date": {
        "$gte": p[4]["date_from"].isoformat(), "$lte": p[4]["date_to"].isoformat()}},
        {k: 1 for k in ("usage_date", "genai_tokens", "genai_cost_usd", "cost_per_1k_tokens_usd")}),
        key=lambda r: r["usage_date"], reverse=True)
    md = ["# AstraDB: carga de Gold y consultas\n",
          f"Base AstraDB serverless (AWS us-east-2), keyspace `{cfg['cassandra']['keyspace']}`, tabla `{TABLE}` con "
          "`PRIMARY KEY ((org_id, service), usage_date)` y `usage_date DESC` (igual que `cql/01_schema.cql`). "
          "Generado por `python -m src.jobs.serving_astra_api` (Data API por HTTPS, D19).\n",
          md_table(loads),
          f"## Consulta 1: costos y requests diarios de `{top['org_id']}` / `{top['service']}` entre {d1} y {last_day}\n",
          md_table(q1),
          f"## Consulta 2: Top-N servicios por costo de `{top['org_id']}`, últimos 14 días ({d2} a {last_day})\n",
          md_table(q2),
          f"## Consulta 3: tickets críticos y SLA breach por día ({p[2]['date_from']} a {p[2]['date_to']})\n",
          md_table(q3),
          f"## Consulta 4: revenue mensual en USD de `{top['org_id']}`\n", md_table(q4),
          f"## Consulta 5: tokens GenAI y costo por día de `{top['org_id']}` ({d2} a {last_day})\n", md_table(q5),
          "El CQL equivalente está en `cql/02_queries.cql`; la captura de su ejecución en el CQL console de Astra se "
          "guarda en `evidence/final/astra_cql_console.png`.\n"]
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    (EVIDENCE_DIR / "astra_queries.md").write_text("\n".join(md), encoding="utf-8")
    log.info("consulta1=%d filas consulta2=%d filas", len(q1), len(q2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
