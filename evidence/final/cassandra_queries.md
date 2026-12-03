# Consultas CQL sobre Cassandra

Keyspace `cloud_analytics`. Carga por tabla (INSERT = upsert por clave primaria):

| tabla | rows_before | rows_loaded | rows_after |
|---|---|---|---|
| org_daily_usage_by_service | 0 | 10907 | 10907 |
| tickets_by_severity_date | 0 | 364 | 364 |
| revenue_by_org_month | 0 | 240 | 240 |
| genai_tokens_by_org_date | 0 | 1108 | 1108 |
| cost_anomaly_mart | 0 | 168 | 168 |

## Consulta 1: costos y requests diarios por org y servicio en un rango

```sql
SELECT usage_date, daily_cost_usd, requests, cpu_hours, storage_gb_hours, is_cost_anomaly
FROM cloud_analytics.org_daily_usage_by_service
WHERE org_id = :org_id AND service = :service
  AND usage_date >= :date_from AND usage_date <= :date_to;
```

Parámetros: `{'org_id': 'org_pbhsahxt', 'service': 'genai', 'date_from': '2025-08-25', 'date_to': '2025-08-31'}`

| usage_date | daily_cost_usd | requests | cpu_hours | storage_gb_hours | is_cost_anomaly |
|---|---|---|---|---|---|
| 2025-08-31 | 24.7227 | 225.0 |  | 7.3195 | False |
| 2025-08-30 | 26.0125 | 219.0 | 1.0443 | 14.1327 | False |
| 2025-08-29 | 16.3479 | 128.0 |  |  | False |
| 2025-08-28 | 30.9271 | 239.0 |  | 24.425 | False |
| 2025-08-27 | 0.3645 |  | 3.4663 |  | False |
| 2025-08-26 | 23.4376 | 212.0 | 5.3825 | 12.4057 | False |
| 2025-08-25 | 50.7381 | 372.0 | 5.7724 |  | False |

## Consulta 2: Top-N servicios por costo, últimos 14 días

```sql
SELECT service, SUM(daily_cost_usd) AS cost_14d_usd, SUM(requests) AS requests_14d
FROM cloud_analytics.org_daily_usage_by_service
WHERE org_id = :org_id
  AND service IN ('analytics', 'compute', 'database', 'genai', 'networking', 'storage')
  AND usage_date >= :date_from AND usage_date <= :date_to
GROUP BY org_id, service;
```

Parámetros: `{'org_id': 'org_pbhsahxt', 'date_from': '2025-08-18', 'date_to': '2025-08-31'}`

| service | cost_14d_usd | requests_14d |
|---|---|---|
| genai | 427.1866 | 3354.0 |
| compute | 186.3794 | 2278.0 |
| database | 66.1505 | 1193.0 |
| analytics | 37.742 | 502.0 |
| networking | 28.1249 | 2676.0 |
| storage | 22.1293 | 993.0 |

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

Parámetros: `{'org_id': 'org_pbhsahxt'}`

| month | subtotal_usd | credits_usd | taxes_usd | net_revenue_usd | total_billed_usd | currencies | avg_fx_to_usd |
|---|---|---|---|---|---|---|---|
| 2025-08-01 | 2116.2 | 26.78 | 444.4 | 2089.42 | 2533.82 | USD | 1.03282 |
| 2025-07-01 | 999.87 | 0.0 | 209.98 | 999.87 | 1209.85 | EUR | 1.09929 |
| 2025-06-01 | 0.77 | 0.0 | 0.16 | 0.77 | 0.93 | ARS | 0.00147 |

## Consulta 5: tokens GenAI y costo estimado por día

```sql
SELECT usage_date, genai_tokens, genai_cost_usd, cost_per_1k_tokens_usd
FROM cloud_analytics.genai_tokens_by_org_date
WHERE org_id = :org_id AND usage_date >= :date_from AND usage_date <= :date_to;
```

Parámetros: `{'org_id': 'org_pbhsahxt', 'date_from': '2025-08-18', 'date_to': '2025-08-31'}`

| usage_date | genai_tokens | genai_cost_usd | cost_per_1k_tokens_usd |
|---|---|---|---|
| 2025-08-31 | 2488 | 24.7227 | 9.936777 |
| 2025-08-30 | 2997 | 26.0125 | 8.679513 |
| 2025-08-29 | 193 | 16.3479 | 84.704145 |
| 2025-08-28 | 2884 | 30.9271 | 10.723682 |
| 2025-08-27 | 745 | 0.3645 | 0.489262 |
| 2025-08-26 | 2940 | 23.4376 | 7.971973 |
| 2025-08-25 | 4046 | 50.7381 | 12.540311 |
| 2025-08-24 | 2601 | 19.2994 | 7.419992 |
| 2025-08-23 | 991 | 2.5319 | 2.554894 |
| 2025-08-22 | 2389 | 34.3109 | 14.362034 |
| 2025-08-21 | 7424 | 96.4327 | 12.989318 |
| 2025-08-20 | 3255 | 58.5554 | 17.98937 |
| 2025-08-19 | 830 | 12.8429 | 15.473373 |
| 2025-08-18 | 3752 | 30.663 | 8.172441 |

## Consulta 6 (apoyo): anomalías de costo de la organización

```sql
SELECT usage_date, service, daily_cost_usd, cost_median_org_service, cost_robust_z, cost_vs_median, direction
FROM cloud_analytics.cost_anomaly_mart
WHERE org_id = :org_id;
```

Parámetros: `{'org_id': 'org_pbhsahxt'}`

| usage_date | service | daily_cost_usd | cost_median_org_service | cost_robust_z | cost_vs_median | direction |
|---|---|---|---|---|---|---|
| 2025-08-21 | genai | 96.4327 | 23.4376 | 4.528 | 4.11 | alza |
| 2025-08-10 | analytics | 24.4113 | 8.8569 | 5.394 | 2.76 | alza |
| 2025-08-04 | analytics | 26.2763 | 8.8569 | 6.04 | 2.97 | alza |
| 2025-07-18 | genai | 96.1697 | 23.4376 | 4.512 | 4.1 | alza |
| 2025-07-09 | analytics | 21.3571 | 8.8569 | 4.334 | 2.41 | alza |
| 2025-07-06 | compute | 46.3282 | 14.977699999999999 | 3.898 | 3.09 | alza |
