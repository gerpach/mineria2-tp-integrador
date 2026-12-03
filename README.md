## Trabajo Práctico Integrador (Minería de Datos II · ISTEA 2C 2026)

Pipeline ETL + Streaming + Serving para un proveedor de nube: PySpark, Structured Streaming, Parquet y Cassandra/AstraDB. Dominios: **FinOps, Soporte y Producto/Usage**.

> **Estado: MVP final (09/12/2026).** Pipeline ejecutable Landing → Bronze → Silver → Gold → Cassandra con los marts de FinOps, Soporte y GenAI y las **5 consultas obligatorias** respondidas desde Cassandra. La Primera entrega (diseño) sigue en `docs/DISENO.md`; la Segunda, en `evidence/entrega2/`.

## Documentación
| Documento | Contenido |
|---|---|
| [docs/ARQUITECTURA_v2.md](docs/ARQUITECTURA_v2.md) | **Arquitectura implementada (v2)**, cambios respecto de v1, correspondencia con el código |
| [docs/PLAN_CORRECCIONES.md](docs/PLAN_CORRECCIONES.md) | Feedback de E1 y cómo se corrigió |
| [docs/GOBIERNO.md](docs/GOBIERNO.md) | Controles de calidad, metadatos, linaje, seguridad, responsabilidades |
| [docs/BACKLOG.md](docs/BACKLOG.md) | Backlog del MVP final y su estado |
| [docs/DISENO.md](docs/DISENO.md) | Documento de diseño de la Primera entrega (v1) |
| [docs/diccionario_datos.md](docs/diccionario_datos.md) | Diccionario de datos: Landing, Bronze, Silver, Gold, Cassandra |
| [DECISIONS.md](DECISIONS.md) | Registro de decisiones (D1–D24) |
| [evidence/final/](evidence/final/) | Evidencias del MVP final (ver tabla abajo) |
| [evidence/entrega2/](evidence/entrega2/) | Evidencias de ejecución de E2 |

## Equipo
| Integrante | Rol principal | Rol de apoyo |
|---|---|---|
| Giuliano Gambino | Silver, Gold y anomalías | Serving Cassandra/AstraDB y consultas |
| Gabriela Romero | Serving Cassandra/AstraDB y consultas | Ingesta batch y streaming (Bronze) |
| Mayra Garate | Ingesta batch y streaming (Bronze) | Calidad, quarantine y gobierno |
| Germán Pacheco | Calidad, quarantine y gobierno | Silver, Gold y anomalías |

Roles y responsables por área: completar en `docs/GOBIERNO.md` (pendiente del equipo).

## Estructura
```
README.md  DECISIONS.md  requirements.txt  .gitignore
config/      settings.example.yaml (defaults = decisiones cerradas, sin credenciales)
src/common/  config, sesión Spark, esquemas, reglas de calidad, anomalías, logs, evidencias
src/jobs/    bronze_batch · bronze_stream · silver · gold · serving
src/pipeline.py        orquestador (todas las etapas, --steps, --skip, --reset)
src/experiments/       experimentos de dedup/late data e idempotencia
src/exploration/       scripts de perfilado de E1 (solo lectura)
cql/         01_schema.cql (keyspace y 5 tablas) · 02_queries.cql (5 consultas obligatorias + 1 de apoyo)
tests/       pytest (config, calidad, streaming, anomalías, Gold, reset)
infra/       docker-compose.yml con Cassandra 4.1 local
notebooks/   entrega2_colab.ipynb (correr todo en Google Colab)
data/sample/ CSV completos + 1 archivo JSONL de eventos (para correr rápido)
docs/  evidence/
```
Data Lake (fuera del repo, `.gitignore`): `datalake/{landing,bronze,silver,gold,quarantine,_checkpoints}/`. **Landing es inmutable.**

## Quickstart

### Requisitos
- Python 3.10 o 3.11, Java 17 (o 11) y `pip install -r requirements.txt` (PySpark 3.5.3, cassandra-driver 3.29+, pytest).
- Linux, macOS, WSL o Google Colab. En Windows nativo PySpark necesita además `winutils.exe` (`HADOOP_HOME`) para escribir Parquet: recomendamos WSL o Colab.
- Para el serving: Docker (Cassandra local) **o** una base AstraDB.

### 1. Instalar
```bash
git clone https://github.com/gerpach/mineria2-tp-integrador.git && cd mineria2-tp-integrador
python -m venv .venv && source .venv/bin/activate        # Windows/WSL: igual dentro de WSL
pip install -r requirements.txt
```

### 2. Levantar Cassandra (opción local)
```bash
docker compose -f infra/docker-compose.yml up -d          # esperar ~60 s
```
Opción AstraDB: copiar `.env.example` a `.env` (está en `.gitignore`) y completar `CASSANDRA_MODE=astra`, `ASTRA_BUNDLE_PATH` (secure connect bundle) y `ASTRA_TOKEN` (token de aplicación `AstraCS:...`). El pipeline lee `.env` solo. El keyspace `cloud_analytics` se crea desde la consola de Astra; la tabla la crea el pipeline.

### 3. Correr el pipeline
```bash
# a) Con la muestra versionada (data/sample, ~1 minuto)
python -m src.pipeline

# b) Con los datos completos (120 archivos): apuntar a la carpeta landing del equipo
export LANDING_DIR="/ruta/datalake/landing"   LAKE_ROOT="/ruta/datalake"
python -m src.pipeline

# Sin Cassandra disponible:
python -m src.pipeline --skip serving

# AstraDB cuando la red bloquea el puerto CQL (usa la Data API por HTTPS; ASTRA_TOKEN y ASTRA_DB_ID en .env):
python -m src.pipeline --skip serving && python -m src.jobs.serving_astra_api
```
Cada corrida escribe el log `evidence/final/logs/pipeline_<run_id>.log`, `evidence/final/run_summary.md` (rutas, archivos, tamaños, conteos) y `evidence/final/cassandra_queries.md` (las 6 consultas con resultados).

### 4. Experimentos e idempotencia
```bash
python -m src.experiments.dedup_late_data     # dedup + late data (watermark 10 min vs 61 días)
python -m src.experiments.idempotencia        # re-ejecuta todo y compara conteos (agregar --skip-serving sin Cassandra)
```

### 5. Tests
```bash
python -m pytest -q          # 20 tests, ~30 s, no necesitan Cassandra ni los datos completos
```

### 6. Limpieza / reinicio
```bash
python -m src.pipeline --reset                     # borra bronze, silver, gold, quarantine y _checkpoints (nunca landing)
docker compose -f infra/docker-compose.yml down    # baja Cassandra
```

### Configuración
`config/settings.example.yaml` (o una copia en `config/settings.yaml`, que no se versiona). Variables de entorno que la pisan: `LANDING_DIR`, `LAKE_ROOT`, `WATERMARK`, `CASSANDRA_MODE`, `CASSANDRA_HOST`, `ASTRA_*`, `TP_CONFIG`.

| Clave | Default | Decisión |
|---|---|---|
| `streaming.watermark` | `61 days` | D9 |
| `streaming.max_files_per_trigger` | 5 | micro-lotes de 1 800 eventos |
| `write.coalesce` | 1 | D10 (parámetro de la demo, no política) |
| `quality.min_cost_increment_usd` | -0.01 | Q2 |
| `anomaly.threshold` / `min_days` | 3.5 / 7 | D6, D15 |
| `cassandra.mode` | local | D17 |

### Solución de problemas
- `Landing no encontrado`: revisar `LANDING_DIR` (debe contener los CSV y `usage_events_stream/`).
- `NoHostAvailable` en serving: Cassandra todavía está arrancando; esperar y reintentar, o usar `--skip serving`.
- Se cambió el watermark o los archivos de entrada y el streaming "no lee nada": el checkpoint recuerda lo procesado; correr `--reset`.
- `java.lang.UnsupportedClassVersionError` / errores de Java: usar Java 17.

## Evidencias del MVP final

> Generadas con los datos completos (120 archivos, 43 200 eventos) y Cassandra 4.1 local: 40 956 eventos en Silver, 2 244 en quarantine, 11 050 filas en `org_daily_usage_by_service`, 123 anomalías, 240 meses de revenue, 364 días×severidad de tickets y 1 131 días con uso GenAI; re-ejecución con diferencia 0.

| Archivo | Qué muestra |
|---|---|
| [run_summary.md](evidence/final/run_summary.md) | Rutas, archivos, tamaños y conteos por capa, incluidos los 6 marts Gold |
| [cassandra_queries.md](evidence/final/cassandra_queries.md) | CQL, parámetros y resultados de las **5 consultas obligatorias** (+ anomalías) desde Cassandra |
| [idempotencia.md](evidence/final/idempotencia.md) | Re-ejecución completa: diferencia 0 en todas las capas y en las 5 tablas de Cassandra |
| [quarantine_muestras.md](evidence/final/quarantine_muestras.md), [anomalias.md](evidence/final/anomalias.md), [experimentos.md](evidence/final/experimentos.md) | Calidad, componente analítico y dedup/late data |
| [logs/](evidence/final/logs/) | Logs de las corridas |

Gold del MVP final: `org_daily_usage_by_service`, `cost_anomaly_mart`, `revenue_by_org_month` (FinOps), `tickets_by_org_date` y `tickets_by_severity_date` (Soporte), `genai_tokens_by_org_date` (GenAI). Correspondencia con la consigna 7.3 y 7.4 en `docs/diccionario_datos.md`.

## Evidencias de la Segunda entrega (120 archivos, 43 200 eventos)
| Archivo | Qué muestra |
|---|---|
| [run_summary.md](evidence/entrega2/run_summary.md) | Rutas, cantidad de archivos, tamaños y conteos por capa |
| [quarantine_muestras.md](evidence/entrega2/quarantine_muestras.md) | Conteos por regla y muestras de quarantine |
| [experimentos.md](evidence/entrega2/experimentos.md) | Dedup y late data con experimentos controlados |
| [idempotencia.md](evidence/entrega2/idempotencia.md) | Re-ejecución completa: diferencia 0 en todas las capas y en Cassandra |
| [anomalias.md](evidence/entrega2/anomalias.md) | Componente analítico (MAD): métricas y limitaciones |
| [cassandra_queries.md](evidence/entrega2/cassandra_queries.md), [cqlsh_salida.md](evidence/entrega2/cqlsh_salida.md) | CQL y resultados de las dos consultas (Cassandra local) |
| [astra_queries.md](evidence/entrega2/astra_queries.md), [astra_cql_console.png](evidence/entrega2/astra_cql_console.png) | Carga en **AstraDB** (11 050 filas, re-carga sin duplicados) y captura de las dos consultas CQL en el CQL console |
| [logs/](evidence/entrega2/logs/) | Logs de las corridas |

Resultados principales: 43 200 eventos en Bronze (0 duplicados, 0 descartados por watermark) → 40 956 en Silver + 2 244 en quarantine (Q2: 211, Q3: 2 033) → 11 050 filas en Gold (grano único) → 11 050 filas en Cassandra local y en AstraDB; 123 anomalías de costo.

## Evidencia de exploración (Primera entrega)
```bash
python src/exploration/profile_landing_csv.py "<ruta>/datalake/landing"
python src/exploration/profile_usage_events.py "<ruta>/datalake/landing/usage_events_stream"
```
Salidas: `evidence/perfil_fuentes_csv.md` y `evidence/perfil_usage_events.md`.

## Convenciones
snake_case en tablas y columnas · Parquet snappy · columnas técnicas `ingest_ts`, `source_file` y `pipeline_run_id` en Bronze · sin secretos en el repo (variables de entorno) · una decisión relevante = una fila en `DECISIONS.md` · cada regla de calidad con su test.

## Próximos pasos
Ver [docs/BACKLOG.md](docs/BACKLOG.md): marts de revenue, soporte y GenAI con sus tablas y las 5 consultas, corrida contra AstraDB, presentación y video.

## Licencia
Licencia: MIT (ver LICENSE). El dataset es sintético y fue provisto por la cátedra de Minería de Datos II.
