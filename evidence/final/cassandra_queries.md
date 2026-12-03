# Consultas CQL sobre Cassandra

Keyspace `cloud_analytics`. Carga por tabla (INSERT = upsert por clave primaria):

| tabla | rows_before | rows_loaded | rows_after |
|---|---|---|---|
| org_daily_usage_by_service | 0 | 11050 | 11050 |
| tickets_by_severity_date | 0 | 364 | 364 |
| revenue_by_org_month | 0 | 240 | 240 |
| genai_tokens_by_org_date | 0 | 1131 | 1131 |
| cost_anomaly_mart | 0 | 123 | 123 |

## Consulta 1: costos y requests diarios por org y servicio en un rango

```sql
SELECT usage_date, daily_cost_usd, requests, cpu_hours, storage_gb_hours, is_cost_anomaly
FROM cloud_analytics.org_daily_usage_by_service
WHERE org_id = :org_id AND service = :service
  AND usage_date >= :date_from AND usage_date <= :date_to;
```

Parámetros: `{'org_id': 'org_chj755nf', 'service': 'genai', 'date_from': '2025-08-25', 'date_to': '2025-08-31'}`

| usage_date | daily_cost_usd | requests | cpu_hours | storage_gb_hours | is_cost_anomaly |
|---|---|---|---|---|---|
| 2025-08-31 | 24.7489 | 217.0 |  | 4.3034 | False |
| 2025-08-30 | 51.846 | 438.0 | 4.5218 |  | False |
| 2025-08-28 | 22.6144 | 122.0 | 1.2213 | 14.4585 | False |
| 2025-08-27 | 62.8106 | 486.0 | 0.6135 | 1.1788 | False |
| 2025-08-26 | 61.6526 | 490.0 | 2.5807 |  | False |

## Consulta 2: Top-N servicios por costo, últimos 14 días

```sql
SELECT service, SUM(daily_cost_usd) AS cost_14d_usd, SUM(requests) AS requests_14d
FROM cloud_analytics.org_daily_usage_by_service
WHERE org_id = :org_id
  AND service IN ('analytics', 'compute', 'database', 'genai', 'networking', 'storage')
  AND usage_date >= :date_from AND usage_date <= :date_to
GROUP BY org_id, service;
```

Parámetros: `{'org_id': 'org_chj755nf', 'date_from': '2025-08-18', 'date_to': '2025-08-31'}`

| service | cost_14d_usd | requests_14d |
|---|---|---|
| genai | 413.26529999999997 | 3210.0 |
| compute | 330.5141 | 3809.0 |
| analytics | 191.8972 | 2314.0 |
| storage | 23.6581 | 997.0 |
| networking | 18.5535 | 1475.0 |

## Consulta 3: tickets críticos y tasa de SLA breach por día, últimos 30 días

```sql
SELECT ticket_date, tickets, sla_breached, sla_breach_rate, avg_csat, orgs_affected
FROM cloud_analytics.tickets_by_severity_date
WHERE severity = :severity AND ticket_date >= :date_from AND ticket_date <= :date_to;
```

Parámetros: `{'severity': 'critical', 'date_from': '2025-08-02', 'date_to': '2025-08-31'}`

| ticket_date | tickets | sla_breached | sla_breach_rate | avg_csat | orgs_affected |
|---|---|---|---|---|---|
| 2025-08-31 | 1 | 0 | 0.0 |  | 1 |
| 2025-08-28 | 1 | 0 | 0.0 | 3.0 | 1 |
| 2025-08-27 | 1 | 0 | 0.0 | 4.0 | 1 |
| 2025-08-24 | 1 | 0 | 0.0 |  | 1 |
| 2025-08-23 | 1 | 0 | 0.0 | 4.0 | 1 |
| 2025-08-20 | 2 | 0 | 0.0 | 4.5 | 2 |
| 2025-08-17 | 1 | 0 | 0.0 | 5.0 | 1 |
| 2025-08-15 | 1 | 0 | 0.0 | 3.0 | 1 |
| 2025-08-12 | 1 | 0 | 0.0 | 4.0 | 1 |
| 2025-08-11 | 1 | 0 | 0.0 | 2.0 | 1 |
| 2025-08-09 | 1 | 0 | 0.0 |  | 1 |
| 2025-08-08 | 1 | 0 | 0.0 | 3.0 | 1 |
| 2025-08-05 | 1 | 0 | 0.0 |  | 1 |
| 2025-08-04 | 2 | 0 | 0.0 | 2.5 | 2 |
| 2025-08-02 | 1 | 0 | 0.0 |  | 1 |

## Consulta 4: revenue mensual con créditos e impuestos, en USD

```sql
SELECT month, subtotal_usd, credits_usd, taxes_usd, net_revenue_usd, total_billed_usd, currencies, avg_fx_to_usd
FROM cloud_analytics.revenue_by_org_month
WHERE org_id = :org_id;
```

Parámetros: `{'org_id': 'org_chj755nf'}`

| month | subtotal_usd | credits_usd | taxes_usd | net_revenue_usd | total_billed_usd | currencies | avg_fx_to_usd |
|---|---|---|---|---|---|---|---|
| 2025-08-01 | 2.35 | 0.0 | 0.49 | 2.35 | 2.84 | ARS | 0.00148 |
| 2025-07-01 | 500.68 | 4.11 | 105.15 | 496.57 | 601.72 | USD | 1.04053 |
| 2025-06-01 | 722.9 | 0.0 | 151.81 | 722.9 | 874.7 | USD | 1.0532 |

## Consulta 5: tokens GenAI y costo estimado por día

```sql
SELECT usage_date, genai_tokens, genai_cost_usd, cost_per_1k_tokens_usd
FROM cloud_analytics.genai_tokens_by_org_date
WHERE org_id = :org_id AND usage_date >= :date_from AND usage_date <= :date_to;
```

Parámetros: `{'org_id': 'org_chj755nf', 'date_from': '2025-08-18', 'date_to': '2025-08-31'}`

| usage_date | genai_tokens | genai_cost_usd | cost_per_1k_tokens_usd |
|---|---|---|---|
| 2025-08-31 | 3349 | 24.7489 | 7.389937 |
| 2025-08-30 | 4812 | 51.846 | 10.774314 |
| 2025-08-28 | 2994 | 22.6144 | 7.55324 |
| 2025-08-27 | 5731 | 62.8106 | 10.959798 |
| 2025-08-26 | 2574 | 61.6526 | 23.952059 |
| 2025-08-24 | 2416 | 31.0379 | 12.846813 |
| 2025-08-23 | 3473 | 45.3625 | 13.061474 |
| 2025-08-22 | 4141 | 40.5274 | 9.786863 |
| 2025-08-21 | 4409 | 49.0904 | 11.134135 |
| 2025-08-20 | 2724 | 1.3197 | 0.484471 |
| 2025-08-19 | 1909 | 2.7799 | 1.456207 |
| 2025-08-18 | 1845 | 19.475 | 10.555556 |

## Consulta 6 (apoyo): anomalías de costo de la organización

```sql
SELECT usage_date, service, daily_cost_usd, cost_median_org_service, cost_robust_z, cost_vs_median, direction
FROM cloud_analytics.cost_anomaly_mart
WHERE org_id = :org_id;
```

Parámetros: `{'org_id': 'org_chj755nf'}`

| usage_date | service | daily_cost_usd | cost_median_org_service | cost_robust_z | cost_vs_median | direction |
|---|---|---|---|---|---|---|
| 2025-08-17 | compute | 222.4364 | 21.634700000000002 | 12.839 | 10.28 | alza |
| 2025-08-09 | compute | 204.7546 | 21.634700000000002 | 11.708 | 9.46 | alza |
| 2025-08-02 | genai | 79.2576 | 23.1382 | 4.494 | 3.43 | alza |
| 2025-07-23 | networking | 23.9456 | 1.3953 | 14.559 | 17.16 | alza |
