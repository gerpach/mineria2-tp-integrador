# Idempotencia: re-ejecución completa del pipeline

Generado por `python -m src.experiments.idempotencia`: toma conteos, vuelve a correr todas las etapas y compara. Mecanismos: checkpoint del streaming (no relee archivos ya procesados), foto diaria de maestros (partición `ingest_date` reemplazada), Silver/Gold recalculados con overwrite y Cassandra con INSERT sobre la misma clave primaria (upsert).

- Filas leídas por el streaming en la re-ejecución: **0** (micro-lotes: 1)

- Filas re-enviadas a Cassandra: **12787** (upsert sobre las mismas claves)



| tabla | antes_de_reejecutar | despues_de_reejecutar | diferencia |
|---|---|---|---|
| bronze/customers_orgs | 80 | 80 | 0 |
| bronze/users | 800 | 800 | 0 |
| bronze/billing_monthly | 240 | 240 | 0 |
| bronze/resources | 400 | 400 | 0 |
| bronze/usage_events | 33840 | 33840 | 0 |
| bronze/support_tickets | 1000 | 1000 | 0 |
| silver/usage_events | 32062 | 32062 | 0 |
| silver/billing_monthly | 240 | 240 | 0 |
| silver/support_tickets | 1000 | 1000 | 0 |
| quarantine/usage_events | 1778 | 1778 | 0 |
| gold/org_daily_usage_by_service | 10907 | 10907 | 0 |
| gold/revenue_by_org_month | 240 | 240 | 0 |
| gold/tickets_by_org_date | 984 | 984 | 0 |
| gold/tickets_by_severity_date | 364 | 364 | 0 |
| gold/genai_tokens_by_org_date | 1108 | 1108 | 0 |
| gold/cost_anomaly_mart | 168 | 168 | 0 |
| gold: suma daily_cost_usd | 110405.3009 | 110405.3009 | 0.0 |
| cassandra org_daily_usage_by_service (COUNT) | 10907 | 10907 | 0 |
| cassandra tickets_by_severity_date (COUNT) | 364 | 364 | 0 |
| cassandra revenue_by_org_month (COUNT) | 240 | 240 | 0 |
| cassandra genai_tokens_by_org_date (COUNT) | 1108 | 1108 | 0 |
| cassandra cost_anomaly_mart (COUNT) | 168 | 168 | 0 |


**Resultado: sin duplicados (diferencia 0 en todas las capas)**
