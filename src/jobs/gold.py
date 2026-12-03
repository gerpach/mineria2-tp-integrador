"""Silver -> Gold. Marts por dominio (consigna 7.3):
- FinOps   org_daily_usage_by_service (org_id, usage_date, service): uso, costos y score MAD (D6/D15).
- FinOps   revenue_by_org_month (org_id, month): revenue en USD con créditos, impuestos y FX (D4/D5).
- FinOps   cost_anomaly_mart (org_id, usage_date, service): anomalías con contexto del costo.
- Soporte  tickets_by_org_date (org_id, ticket_date, severity) y tickets_by_severity_date (severity, ticket_date).
- GenAI    genai_tokens_by_org_date (org_id, usage_date): tokens y costo estimado."""
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..common.anomaly import add_mad_anomaly
from ..common.config import lake_path
from ..common.evidence import rel
from .silver import maybe_coalesce

log = logging.getLogger("tp.gold")

GRAIN = ["org_id", "usage_date", "service"]


def build_org_daily_usage(silver: DataFrame, threshold: float, min_days: int) -> DataFrame:
    daily = silver.groupBy(*GRAIN).agg(
        F.round(F.sum("cost_usd"), 4).alias("daily_cost_usd"),
        F.round(F.sum("requests"), 2).alias("requests"),
        F.round(F.sum("cpu_hours"), 4).alias("cpu_hours"),
        F.round(F.sum("storage_gb_hours"), 4).alias("storage_gb_hours"),
        F.sum("genai_tokens").alias("genai_tokens"),
        F.round(F.sum("carbon_kg"), 6).alias("carbon_kg"),
        F.count("*").alias("events_count"),
        F.sum(F.col("flag_cost_spike").cast("int")).alias("spike_events"),
        F.first("org_name", ignorenulls=True).alias("org_name"),
        F.first("industry", ignorenulls=True).alias("industry"),
        F.first("plan_tier", ignorenulls=True).alias("plan_tier"),
    )
    return add_mad_anomaly(daily, "daily_cost_usd", ["org_id", "service"], threshold, min_days)


def build_revenue_by_org_month(billing: DataFrame) -> DataFrame:
    return billing.groupBy("org_id", "month").agg(
        F.round(F.sum("subtotal_usd"), 2).alias("subtotal_usd"),
        F.round(F.sum("credits_usd"), 2).alias("credits_usd"),
        F.round(F.sum("taxes_usd"), 2).alias("taxes_usd"),
        F.round(F.sum("net_revenue_usd"), 2).alias("net_revenue_usd"),
        F.round(F.sum("total_billed_usd"), 2).alias("total_billed_usd"),
        F.count("*").alias("invoices"),
        F.concat_ws(",", F.array_sort(F.collect_set("currency"))).alias("currencies"),
        F.round(F.avg("exchange_rate_to_usd"), 6).alias("avg_fx_to_usd"),
        F.max(F.col("flag_credits_null").cast("int")).cast("boolean").alias("flag_credits_null"),
        F.max(F.col("flag_negative_subtotal").cast("int")).cast("boolean").alias("flag_negative_subtotal"),
    )


def _ticket_metrics():
    return [F.count("*").alias("tickets"),
            F.sum(F.col("sla_breached").cast("int")).alias("sla_breached"),
            F.round(F.avg(F.col("sla_breached").cast("double")), 4).alias("sla_breach_rate"),
            F.round(F.avg("csat"), 2).alias("avg_csat"),
            F.count("csat").alias("csat_responses"),
            F.sum(F.col("is_open").cast("int")).alias("open_tickets")]


def build_tickets_by_org_date(tickets: DataFrame) -> DataFrame:
    return tickets.groupBy("org_id", "ticket_date", "severity").agg(*_ticket_metrics())


def build_tickets_by_severity_date(tickets: DataFrame) -> DataFrame:
    """Vista de serving para la consulta 3 (tickets críticos y SLA breach por día, todas las orgs)."""
    return tickets.groupBy("severity", "ticket_date").agg(*_ticket_metrics(),
                                                         F.countDistinct("org_id").alias("orgs_affected"))


def build_genai_tokens_by_org_date(daily: DataFrame) -> DataFrame:
    """Desde el mart diario: tokens (solo existen en eventos v2 de genai) y costo del servicio genai."""
    return (daily.where(F.col("service") == "genai")
                 .groupBy("org_id", "usage_date").agg(
                     F.sum("genai_tokens").alias("genai_tokens"),
                     F.round(F.sum("daily_cost_usd"), 4).alias("genai_cost_usd"),
                     F.round(F.sum("requests"), 2).alias("genai_requests"),
                     F.first("org_name", ignorenulls=True).alias("org_name"))
                 .withColumn("cost_per_1k_tokens_usd",
                             F.when(F.col("genai_tokens") > 0,
                                    F.round(F.col("genai_cost_usd") / F.col("genai_tokens") * 1000, 6))))


def build_cost_anomaly_mart(daily: DataFrame) -> DataFrame:
    return (daily.where("is_cost_anomaly")
                 .select("org_id", "usage_date", "service", "daily_cost_usd", "cost_median_org_service",
                         "cost_robust_z", "spike_events", "events_count", "org_name", "industry", "plan_tier")
                 .withColumn("cost_vs_median", F.round(F.col("daily_cost_usd") / F.col("cost_median_org_service"), 2))
                 .withColumn("direction", F.when(F.col("cost_robust_z") > 0, "alza").otherwise("baja")))


def _write(df: DataFrame, cfg: dict, name: str, partition: str | None = None) -> dict:
    out = lake_path(cfg, "gold", name)
    w = maybe_coalesce(df, cfg).write.mode("overwrite")
    (w.option("partitionOverwriteMode", "static").partitionBy(partition) if partition else w).parquet(out)
    return {"rows": df.sparkSession.read.parquet(out).count(), "path": rel(out)}


def run_secondary_marts(spark: SparkSession, cfg: dict, run_id: str, daily: DataFrame) -> dict:
    billing = spark.read.parquet(lake_path(cfg, "silver", "billing_monthly"))
    tickets = spark.read.parquet(lake_path(cfg, "silver", "support_tickets"))
    marts = {
        "revenue_by_org_month": build_revenue_by_org_month(billing),
        "tickets_by_org_date": build_tickets_by_org_date(tickets),
        "tickets_by_severity_date": build_tickets_by_severity_date(tickets),
        "genai_tokens_by_org_date": build_genai_tokens_by_org_date(daily),
        "cost_anomaly_mart": build_cost_anomaly_mart(daily),
    }
    out = {}
    for name, df in marts.items():
        out[name] = _write(df.withColumn("gold_run_id", F.lit(run_id)), cfg, name)
        log.info("gold/%s filas=%d", name, out[name]["rows"])
    return out


def run(spark: SparkSession, cfg: dict, run_id: str) -> dict:
    silver = spark.read.parquet(lake_path(cfg, "silver", "usage_events"))
    a = cfg["anomaly"]
    gold = build_org_daily_usage(silver, float(a["threshold"]), int(a["min_days"])).withColumn("gold_run_id", F.lit(run_id))
    out = lake_path(cfg, "gold", "org_daily_usage_by_service")
    maybe_coalesce(gold, cfg).write.mode("overwrite").option(
        "partitionOverwriteMode", "static").partitionBy("usage_date").parquet(out)
    g = spark.read.parquet(out)
    n = g.count()
    n_keys = g.select(*GRAIN).distinct().count()
    n_anom = g.where("is_cost_anomaly").count()
    log.info("gold/org_daily_usage_by_service filas=%d claves únicas=%d anomalías=%d", n, n_keys, n_anom)
    write_anomaly_evidence(g, a)
    marts = run_secondary_marts(spark, cfg, run_id, g)
    return {"rows": n, "distinct_grain_keys": n_keys, "anomalies": n_anom, "path": rel(out),
            "cost_total_usd": round(g.agg(F.sum("daily_cost_usd")).first()[0] or 0, 2), "marts": marts}


def write_anomaly_evidence(g: DataFrame, a: dict):
    """Métricas del componente analítico. No hay etiquetas reales: se usan los spikes >= umbral
    (eventos con costo extremo inyectados en el dataset) como pseudo-etiqueta para estimar cobertura."""
    from ..common.evidence import EVIDENCE_DIR, md_table
    scored = g.where(F.col("cost_robust_z").isNotNull())
    flagged = g.where("is_cost_anomaly")
    with_spike = g.where("spike_events > 0")
    tp = flagged.where("spike_events > 0").count()
    n_flag, n_spike = flagged.count(), with_spike.count()
    metrics = [
        {"métrica": "filas del mart (org, día, servicio)", "valor": g.count()},
        {"métrica": "filas con score (grupo con >= min_days y MAD > 0)", "valor": scored.count()},
        {"métrica": f"filas marcadas |robust_z| > {a['threshold']}", "valor": n_flag},
        {"métrica": "tasa de anomalías", "valor": f"{n_flag / max(g.count(), 1):.2%}"},
        {"métrica": "filas que contienen al menos un spike de costo", "valor": n_spike},
        {"métrica": "spikes detectados (cobertura sobre pseudo-etiqueta)", "valor": f"{tp} de {n_spike} ({tp / max(n_spike, 1):.0%})"},
        {"métrica": "anomalías que contienen un spike (precisión sobre pseudo-etiqueta)", "valor": f"{tp} de {n_flag} ({tp / max(n_flag, 1):.0%})"},
    ]
    top = [r.asDict() for r in flagged.select("org_id", "usage_date", "service", "daily_cost_usd",
                                                "cost_median_org_service", "cost_robust_z", "spike_events")
           .orderBy(F.desc("cost_robust_z")).limit(10).collect()]
    md = ["# Componente analítico: anomalías de costo (MAD robusto)\n",
          f"Método (D6): por cada `(org_id, service)` se calcula la mediana y el MAD del costo diario; "
          f"`robust_z = 0.6745 * (x - mediana) / MAD`; se marca `is_cost_anomaly` si `|robust_z| > {a['threshold']}` "
          f"y el grupo tiene al menos {a['min_days']} días. Columnas en Gold y en Cassandra: `cost_robust_z`, "
          "`is_cost_anomaly`, `cost_median_org_service` (contexto).\n",
          md_table(metrics), "## Top 10 anomalías por score\n", md_table(top),
          "## Limitaciones\n",
          "- No hay etiquetas reales de anomalía: la cobertura y precisión se estiman contra los spikes de costo "
          "(pseudo-etiqueta), que no son la única forma de anomalía (también hay caídas y días con muchos eventos).\n"
          "- Con ~60 días por grupo la mediana es estable, pero grupos con pocos días no se puntúan (`cost_robust_z` nulo).\n"
          "- Los costos negativos (Q2) quedan en quarantine y no entran al score; se analizan aparte.\n"]
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    (EVIDENCE_DIR / "anomalias.md").write_text("\n".join(md), encoding="utf-8")
