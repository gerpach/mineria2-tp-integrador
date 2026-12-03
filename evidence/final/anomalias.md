# Componente analítico: anomalías de costo (MAD robusto)

Método (D6): por cada `(org_id, service)` se calcula la mediana y el MAD del costo diario; `robust_z = 0.6745 * (x - mediana) / MAD`; se marca `is_cost_anomaly` si `|robust_z| > 3.5` y el grupo tiene al menos 7 días. Columnas en Gold y en Cassandra: `cost_robust_z`, `is_cost_anomaly`, `cost_median_org_service` (contexto).

| métrica | valor |
|---|---|
| filas del mart (org, día, servicio) | 10907 |
| filas con score (grupo con >= min_days y MAD > 0) | 10907 |
| filas marcadas |robust_z| > 3.5 | 168 |
| tasa de anomalías | 1.54% |
| filas que contienen al menos un spike de costo | 34 |
| spikes detectados (cobertura sobre pseudo-etiqueta) | 34 de 34 (100%) |
| anomalías que contienen un spike (precisión sobre pseudo-etiqueta) | 34 de 168 (20%) |

## Top 10 anomalías por score

| org_id | usage_date | service | daily_cost_usd | cost_median_org_service | cost_robust_z | spike_events |
|---|---|---|---|---|---|---|
| org_okep7y6w | 2025-07-03 | compute | 201.8615 | 10.1592 | 49.834 | 1 |
| org_x7eedtjv | 2025-08-23 | compute | 210.8079 | 10.412500000000001 | 41.971 | 1 |
| org_d14ve92m | 2025-07-20 | analytics | 181.7988 | 8.3988 | 40.467 | 1 |
| org_w3zp08j3 | 2025-07-05 | networking | 27.4203 | 1.3207499999999999 | 34.183 | 0 |
| org_y9v86wzs | 2025-07-08 | networking | 20.3979 | 1.3179 | 34.046 | 0 |
| org_w3zp08j3 | 2025-07-16 | networking | 26.4157 | 1.3207499999999999 | 32.867 | 0 |
| org_5935a0l7 | 2025-07-09 | compute | 271.6195 | 16.1381 | 29.603 | 1 |
| org_5935a0l7 | 2025-07-15 | compute | 264.4856 | 16.1381 | 28.776 | 1 |
| org_i7p5tb94 | 2025-08-27 | storage | 57.745 | 3.38075 | 25.419 | 0 |
| org_g8sbi4q2 | 2025-08-05 | database | 142.947 | 8.0045 | 23.653 | 1 |

## Limitaciones

- No hay etiquetas reales de anomalía: la cobertura y precisión se estiman contra los spikes de costo (pseudo-etiqueta), que no son la única forma de anomalía (también hay caídas y días con muchos eventos).
- Con ~60 días por grupo la mediana es estable, pero grupos con pocos días no se puntúan (`cost_robust_z` nulo).
- Los costos negativos (Q2) quedan en quarantine y no entran al score; se analizan aparte.
