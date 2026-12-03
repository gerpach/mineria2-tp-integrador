# Resumen de corrida `20261203T224629Z`

- Landing: `datalake/landing` | watermark: `61 days` | maxFilesPerTrigger: 5 | coalesce: 1

## Rutas, archivos y tamaños

| tabla | ruta | parquet_files | partitions | size_kb | avg_file_kb |
|---|---|---|---|---|---|
| bronze/customers_orgs | datalake/bronze/customers_orgs | 1 | 1 | 6.9 | 6.9 |
| bronze/users | datalake/bronze/users | 1 | 1 | 23.5 | 23.5 |
| bronze/billing_monthly | datalake/bronze/billing_monthly | 1 | 1 | 12.0 | 12.0 |
| bronze/resources | datalake/bronze/resources | 1 | 1 | 11.8 | 11.8 |
| bronze/usage_events | datalake/bronze/usage_events | 1440 | 60 | 10575.6 | 7.3 |
| silver/customers_orgs | datalake/silver/customers_orgs | 1 | 1 | 7.2 | 7.2 |
| silver/resources | datalake/silver/resources | 1 | 1 | 12.9 | 12.9 |
| silver/usage_events | datalake/silver/usage_events | 60 | 60 | 3187.3 | 53.1 |
| quarantine/usage_events | datalake/quarantine/usage_events | 8 | 2 | 215.5 | 26.9 |
| bronze/support_tickets | datalake/bronze/support_tickets | 1 | 1 | 18.8 | 18.8 |
| silver/billing_monthly | datalake/silver/billing_monthly | 1 | 1 | 22.9 | 22.9 |
| silver/support_tickets | datalake/silver/support_tickets | 1 | 1 | 22.4 | 22.4 |
| gold/org_daily_usage_by_service | datalake/gold/org_daily_usage_by_service | 60 | 60 | 895.1 | 14.9 |
| gold/revenue_by_org_month | datalake/gold/revenue_by_org_month | 1 | 1 | 12.6 | 12.6 |
| gold/tickets_by_org_date | datalake/gold/tickets_by_org_date | 1 | 1 | 7.9 | 7.9 |
| gold/tickets_by_severity_date | datalake/gold/tickets_by_severity_date | 1 | 1 | 5.7 | 5.7 |
| gold/genai_tokens_by_org_date | datalake/gold/genai_tokens_by_org_date | 1 | 1 | 25.3 | 25.3 |
| gold/cost_anomaly_mart | datalake/gold/cost_anomaly_mart | 1 | 1 | 9.6 | 9.6 |

## Conteos por etapa

### bronze_batch
```json
{
  "customers_orgs": {
    "landing_rows": 80,
    "corrupt_rows": 0,
    "bronze_rows": 80,
    "duplicates_removed": 0,
    "path": "datalake/bronze/customers_orgs"
  },
  "users": {
    "landing_rows": 800,
    "corrupt_rows": 0,
    "bronze_rows": 800,
    "duplicates_removed": 0,
    "path": "datalake/bronze/users"
  },
  "billing_monthly": {
    "landing_rows": 240,
    "corrupt_rows": 0,
    "bronze_rows": 240,
    "duplicates_removed": 0,
    "path": "datalake/bronze/billing_monthly"
  },
  "resources": {
    "landing_rows": 400,
    "corrupt_rows": 0,
    "bronze_rows": 400,
    "duplicates_removed": 0,
    "path": "datalake/bronze/resources"
  },
  "support_tickets": {
    "landing_rows": 1000,
    "corrupt_rows": 0,
    "bronze_rows": 1000,
    "duplicates_removed": 0,
    "path": "datalake/bronze/support_tickets"
  },
  "seconds": 10.4
}
```

### bronze_stream
```json
{
  "micro_batches": 24,
  "input_rows_this_run": 43200,
  "dropped_by_watermark": 0,
  "bronze_rows_total": 43200,
  "path": "datalake/bronze/usage_events",
  "checkpoint": "datalake/_checkpoints/bronze_usage_events",
  "seconds": 31.1
}
```

### silver
```json
{
  "bronze_rows": 43200,
  "duplicates_removed": 0,
  "silver_rows": 40956,
  "quarantine_rows": 2244,
  "quarantine_by_rule": {
    "Q3_unit_null_with_value": 2033,
    "Q2_cost_below_min": 211
  },
  "flags": {
    "flag_value_cast_failed": 0,
    "flag_cost_spike": 46,
    "flag_event_before_resource": 7006,
    "flag_genai_tokens_out_of_rule": 0
  },
  "schema_versions": {
    "2": 30755,
    "1": 10201
  },
  "path": "datalake/silver/usage_events",
  "quarantine_path": "datalake/quarantine/usage_events",
  "masters": {
    "billing_monthly": {
      "rows": 240,
      "flag_credits_null": 137,
      "flag_negative_subtotal": 13,
      "flag_fx_missing": 0
    },
    "support_tickets": {
      "rows": 1000,
      "flag_csat_out_of_range": 40,
      "flag_resolved_before_created": 0,
      "is_open": 240
    }
  },
  "seconds": 19.4
}
```

### gold
```json
{
  "rows": 11050,
  "distinct_grain_keys": 11050,
  "anomalies": 123,
  "path": "datalake/gold/org_daily_usage_by_service",
  "cost_total_usd": 141241.43,
  "marts": {
    "revenue_by_org_month": {
      "rows": 240,
      "path": "datalake/gold/revenue_by_org_month"
    },
    "tickets_by_org_date": {
      "rows": 984,
      "path": "datalake/gold/tickets_by_org_date"
    },
    "tickets_by_severity_date": {
      "rows": 364,
      "path": "datalake/gold/tickets_by_severity_date"
    },
    "genai_tokens_by_org_date": {
      "rows": 1131,
      "path": "datalake/gold/genai_tokens_by_org_date"
    },
    "cost_anomaly_mart": {
      "rows": 123,
      "path": "datalake/gold/cost_anomaly_mart"
    }
  },
  "seconds": 6.7
}
```

### serving
```json
{
  "keyspace": "cloud_analytics",
  "tables": {
    "org_daily_usage_by_service": {
      "rows_before": 0,
      "rows_loaded": 11050,
      "rows_after": 11050
    },
    "tickets_by_severity_date": {
      "rows_before": 0,
      "rows_loaded": 364,
      "rows_after": 364
    },
    "revenue_by_org_month": {
      "rows_before": 0,
      "rows_loaded": 240,
      "rows_after": 240
    },
    "genai_tokens_by_org_date": {
      "rows_before": 0,
      "rows_loaded": 1131,
      "rows_after": 1131
    },
    "cost_anomaly_mart": {
      "rows_before": 0,
      "rows_loaded": 123,
      "rows_after": 123
    }
  },
  "rows_before": 0,
  "rows_loaded": 12908,
  "rows_after": 12908,
  "seconds": 7.3
}
```
