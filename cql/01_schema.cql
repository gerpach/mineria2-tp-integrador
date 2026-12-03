-- Keyspace (solo Cassandra local; en AstraDB el keyspace se crea desde la consola).
CREATE KEYSPACE IF NOT EXISTS cloud_analytics
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Query-first (D7, D14): la partición (org_id, service) responde "una org y un servicio";
-- usage_date como clustering DESC permite rangos de fechas ordenados sin ALLOW FILTERING.
-- La clave primaria es el grano del mart: re-cargar = upsert (idempotencia).
CREATE TABLE IF NOT EXISTS cloud_analytics.org_daily_usage_by_service (
  org_id            text,
  service           text,
  usage_date        date,
  daily_cost_usd    double,
  requests          double,
  cpu_hours         double,
  storage_gb_hours  double,
  genai_tokens      bigint,
  carbon_kg         double,
  events_count      int,
  spike_events      int,
  cost_robust_z     double,
  is_cost_anomaly   boolean,
  org_name          text,
  industry          text,
  plan_tier         text,
  gold_run_id       text,
  PRIMARY KEY ((org_id, service), usage_date)
) WITH CLUSTERING ORDER BY (usage_date DESC);

-- ===== MVP final: una tabla por consulta (D7). Todas con la clave = grano del mart (upsert idempotente). =====

-- Consulta 3: tickets críticos y tasa de SLA breach por día (últimos 30 días). Partición = severidad:
-- "severity = 'critical' AND ticket_date >= X" lee una sola partición ordenada por fecha (D20).
CREATE TABLE IF NOT EXISTS cloud_analytics.tickets_by_severity_date (
  severity         text,
  ticket_date      date,
  tickets          int,
  sla_breached     int,
  sla_breach_rate  double,
  avg_csat         double,
  csat_responses   int,
  open_tickets     int,
  orgs_affected    int,
  gold_run_id      text,
  PRIMARY KEY ((severity), ticket_date)
) WITH CLUSTERING ORDER BY (ticket_date DESC);

-- Consulta 4: revenue mensual de una organización, normalizado a USD con créditos e impuestos.
CREATE TABLE IF NOT EXISTS cloud_analytics.revenue_by_org_month (
  org_id                 text,
  month                  date,
  subtotal_usd           double,
  credits_usd            double,
  taxes_usd              double,
  net_revenue_usd        double,
  total_billed_usd       double,
  invoices               int,
  currencies             text,
  avg_fx_to_usd          double,
  flag_credits_null      boolean,
  flag_negative_subtotal boolean,
  gold_run_id            text,
  PRIMARY KEY ((org_id), month)
) WITH CLUSTERING ORDER BY (month DESC);

-- Consulta 5: tokens GenAI y costo estimado por día de una organización.
CREATE TABLE IF NOT EXISTS cloud_analytics.genai_tokens_by_org_date (
  org_id                 text,
  usage_date             date,
  genai_tokens           bigint,
  genai_cost_usd         double,
  genai_requests         double,
  cost_per_1k_tokens_usd double,
  org_name               text,
  gold_run_id            text,
  PRIMARY KEY ((org_id), usage_date)
) WITH CLUSTERING ORDER BY (usage_date DESC);

-- Consulta 6 (apoyo FinOps): anomalías de costo de una organización con su contexto.
CREATE TABLE IF NOT EXISTS cloud_analytics.cost_anomaly_mart (
  org_id                  text,
  usage_date              date,
  service                 text,
  daily_cost_usd          double,
  cost_median_org_service double,
  cost_robust_z           double,
  cost_vs_median          double,
  direction               text,
  spike_events            int,
  events_count            int,
  org_name                text,
  industry                text,
  plan_tier               text,
  gold_run_id             text,
  PRIMARY KEY ((org_id), usage_date, service)
) WITH CLUSTERING ORDER BY (usage_date DESC, service ASC);
