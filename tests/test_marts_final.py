"""Marts del MVP final: revenue en USD (D4/D5), tickets (CSAT y SLA), GenAI y anomalías."""
from datetime import date

from pyspark.sql import Row

from src.jobs.gold import (build_cost_anomaly_mart, build_genai_tokens_by_org_date, build_revenue_by_org_month,
                           build_tickets_by_org_date, build_tickets_by_severity_date)
from src.jobs.silver import conform_billing, conform_tickets

BILLING = ("invoice_id string, org_id string, month date, subtotal double, credits double, taxes double, "
           "currency string, exchange_rate_to_usd double")
TICKETS = ("ticket_id string, org_id string, category string, severity string, created_at date, resolved_at date, "
           "csat double, sla_breached boolean")


def test_billing_usd_credits_null_and_negative_subtotal(spark):
    df = spark.createDataFrame([
        ("i1", "O1", date(2025, 7, 1), 1000.0, None, 210.0, "ars", 0.0015),   # D4: credits nulo -> 0 + flag
        ("i2", "o2", date(2025, 7, 1), -50.0, 5.0, 0.0, "USD", 1.0),          # D5: subtotal negativo se conserva
    ], BILLING)
    out = {r.invoice_id: r for r in conform_billing(df).collect()}
    a, b = out["i1"], out["i2"]
    assert a.org_id == "o1" and a.currency == "ARS" and a.credits == 0.0 and a.flag_credits_null
    assert a.net_revenue_usd == 1.5 and a.total_billed_usd == round(1210 * 0.0015, 4)
    assert b.flag_negative_subtotal and b.net_revenue_usd == -55.0 and not b.flag_credits_null


def test_revenue_by_org_month_grain(spark):
    df = conform_billing(spark.createDataFrame([
        ("i1", "o1", date(2025, 7, 1), 100.0, 10.0, 21.0, "EUR", 1.1),
        ("i2", "o1", date(2025, 7, 1), 50.0, None, 10.0, "USD", 1.0),
    ], BILLING))
    r = build_revenue_by_org_month(df).collect()
    assert len(r) == 1
    assert (r[0].invoices, r[0].currencies, r[0].credits_usd, r[0].net_revenue_usd) == (2, "EUR,USD", 11.0, 149.0)
    assert r[0].flag_credits_null


def test_tickets_csat_out_of_range_and_sla_rate(spark):
    rows = [("t1", "o1", "billing", "Critical", date(2025, 8, 1), date(2025, 8, 2), 7.0, True),
            ("t2", "o2", "billing", "critical", date(2025, 8, 1), None, 4.0, False),
            ("t3", "o1", "billing", "low", date(2025, 8, 1), date(2025, 8, 3), 0.0, False)]
    t = conform_tickets(spark.createDataFrame(rows, TICKETS))
    assert t.where("flag_csat_out_of_range").count() == 2 and t.where("csat IS NULL").count() == 2
    crit = build_tickets_by_severity_date(t).where("severity = 'critical'").first()
    assert (crit.tickets, crit.sla_breached, crit.sla_breach_rate, crit.avg_csat, crit.open_tickets,
            crit.orgs_affected) == (2, 1, 0.5, 4.0, 1, 2)
    assert build_tickets_by_org_date(t).count() == 3


def test_genai_and_anomaly_marts(spark):
    daily = spark.createDataFrame([
        Row(org_id="o1", usage_date=date(2025, 8, 1), service="genai", daily_cost_usd=2.0, requests=10.0,
            genai_tokens=1000, org_name="O", is_cost_anomaly=True, cost_median_org_service=1.0, cost_robust_z=5.0,
            spike_events=1, events_count=3, industry="x", plan_tier="pro"),
        Row(org_id="o1", usage_date=date(2025, 8, 1), service="compute", daily_cost_usd=3.0, requests=5.0,
            genai_tokens=None, org_name="O", is_cost_anomaly=False, cost_median_org_service=3.0, cost_robust_z=0.0,
            spike_events=0, events_count=2, industry="x", plan_tier="pro"),
    ])
    g = build_genai_tokens_by_org_date(daily).collect()
    assert len(g) == 1 and (g[0].genai_tokens, g[0].genai_cost_usd, g[0].cost_per_1k_tokens_usd) == (1000, 2.0, 2.0)
    a = build_cost_anomaly_mart(daily).collect()
    assert len(a) == 1 and a[0].service == "genai" and a[0].cost_vs_median == 2.0 and a[0].direction == "alza"
