# ETL Portfolio: Spotify + Grammys (Airflow + Postgres DW + Google Drive)

Este repositorio implementa un pipeline ETL orquestado con Apache Airflow. Extrae datos desde:

- Un CSV de Spotify.
- Un CSV de Grammys que primero se carga a una base de datos fuente (PostgreSQL) y luego se extrae desde allí.

Luego transforma y fusiona los datasets, y carga:

- Un CSV consolidado a un folder de Google Drive (opcional, via Service Account).
- Un Data Warehouse en PostgreSQL con modelo estrella (dimensiones + tabla de hechos).

## Quickstart (Docker)

1) Crea tu `.env` a partir de `.env.example`.

2) Levanta Airflow:

```bash
docker compose up -d airflow-init
docker compose up -d
```

3) Abre Airflow:

- http://localhost:8080
- Usuario/contraseña: los de `AIRFLOW_ADMIN_USERNAME` / `AIRFLOW_ADMIN_PASSWORD`

4) Ejecuta el DAG:

- DAG: `spotify_grammys_etl`
- Trigger manual desde la UI

Los outputs quedan en:

- CSV final: `data/transformed/spotify_grammys_merged.csv`
- DW: base `warehouse_db` (PostgreSQL)

## Variables de entorno (credenciales)

Se usan variables de entorno (no se versionan secretos).

- PostgreSQL fuente (Grammys): `SOURCE_DB_*`
- PostgreSQL DW: `WAREHOUSE_DB_*`
- Google Drive (opcional):
  - `GDRIVE_ENABLED=true`
  - `GDRIVE_FOLDER_ID=<folder_id>`
  - `GOOGLE_SERVICE_ACCOUNT_JSON_B64=<json_en_base64>`

## DAG (dependencias de tareas)

Flujo lógico:

```mermaid
flowchart LR
  A[extract_spotify] --> AV[validate_spotify] --> C[transform_merge]
  B0[load_grammys] --> B1[extract_grammys] --> BV[validate_grammys] --> C
  C --> MV[validate_merged] --> D[load_dw]
  MV --> E[upload_gdrive]
```

Implementación: [spotify_grammys_etl.py](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/dags/spotify_grammys_etl.py)

## Diagramas

Arquitectura (alto nivel):

```mermaid
flowchart LR
  S[(Spotify CSV)] -->|extract_spotify| AF[Airflow]
  G[(Grammys CSV)] -->|load_grammys| DB1[(Postgres: source_db)]
  DB1 -->|extract_grammys| AF
  AF -->|transform_merge| T[(CSV mergeado)]
  T -->|upload_gdrive| GD[(Google Drive)]
  T -->|load_dw| DB2[(Postgres: warehouse_db)]
  DB2 --> BI[(Dashboard)]
```

Modelo estrella (DW):

```mermaid
erDiagram
  DIM_ARTIST ||--o{ DIM_TRACK : has
  DIM_TRACK ||--o{ FACT_TRACK_AWARD : contributes
  DIM_AWARD ||--o{ FACT_TRACK_AWARD : awarded

  DIM_ARTIST {
    BIGINT artist_key PK
    TEXT artist_name
  }
  DIM_TRACK {
    BIGINT track_key PK
    TEXT track_name
    BIGINT artist_key FK
  }
  DIM_AWARD {
    BIGINT award_key PK
    INT award_year
    TEXT category
    TEXT nominee
    TEXT artist_name
    BOOLEAN winner
  }
  FACT_TRACK_AWARD {
    BIGINT fact_id PK
    BIGINT track_key FK
    BIGINT award_key FK
    NUMERIC popularity
    NUMERIC danceability
    NUMERIC energy
    TIMESTAMPTZ load_ts
  }
```

## Decisiones de diseño

- Join Spotify↔Grammys: se usa `(track_name, artist)` vs `(nominee, artist)` con normalización (`strip` + `casefold`) para minimizar mismatches por mayúsculas/espacios.
- DB fuente (Grammys): el CSV se carga primero a `source_db.grammys_awards` y luego se extrae desde DB para cumplir el requerimiento del workshop.
- DW (modelo estrella): se separan dimensiones (`dim_artist`, `dim_track`, `dim_award`) y hechos (`fact_track_award`) para consultas analíticas (KPIs/gráficos).
- Idempotencia: se usan `UNIQUE` + upserts para evitar duplicados al re-ejecutar el DAG.

## Datasets (estructura esperada)

Los datasets deben existir en `data/raw/`:

- `spotify_dataset.csv`
- `the_grammy_awards.csv`

Intermedios (opcional / depuración): `data/transformed/`

## Data Warehouse (modelo estrella)

Dimensiones:

- `dim_artist(artist_key, artist_name)`
- `dim_track(track_key, track_name, artist_key)`
- `dim_award(award_key, award_year, category, nominee, artist_name, winner)`

Hechos:

- `fact_track_award(fact_id, track_key, award_key, popularity, danceability, energy, load_ts)`

DDL de arranque (Docker init): [00_bootstrap_databases.sql](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/sql/init/00_bootstrap_databases.sql)

## SQL de ejemplo (carga de Grammys a la DB fuente)

El repo incluye SQL que crea las bases (`source_db`, `warehouse_db`) y la tabla `grammys_awards`. La carga real de `the_grammy_awards.csv` a la DB fuente se ejecuta desde el DAG.

Archivo: [00_bootstrap_databases.sql](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/sql/init/00_bootstrap_databases.sql)

## CI (GitHub Actions)

En cada Pull Request:

- Lint con Ruff
- Tests con Pytest (incluye validación de que el DAG se parsea sin errores)

Workflow: [ci.yml](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/.github/workflows/ci.yml)

Secrets recomendados en GitHub (para ejecución real con credenciales):

- `SOURCE_DB_USER`, `SOURCE_DB_PASSWORD`
- `WAREHOUSE_DB_USER`, `WAREHOUSE_DB_PASSWORD`
- `GDRIVE_ENABLED`, `GDRIVE_FOLDER_ID`, `GOOGLE_SERVICE_ACCOUNT_JSON_B64`

## Dashboard (Metabase)

El repo incluye un servicio `metabase` en Docker para cumplir el requisito de dashboard conectado al DW.

1) Levanta los servicios (ver Quickstart).
2) Abre Metabase: http://localhost:3000
3) Conecta la base `warehouse_db`:
   - Host: `postgres`
   - Puerto: `5432`
   - DB: `warehouse_db`
   - Usuario/Password: `WAREHOUSE_DB_USER` / `WAREHOUSE_DB_PASSWORD`

Consultas sugeridas (3 KPIs + 3 gráficos):
También están disponibles en: [dashboard_queries.sql](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/sql/analytics/dashboard_queries.sql)

Evidencia automática (sin UI):

- El DAG genera artefactos en `evidence/` después de `load_dw` (KPIs + CSVs + PNGs).
- Outputs esperados:
  - `evidence/kpis.json`
  - `evidence/chart_winners_by_year.(csv|png)`
  - `evidence/chart_avg_popularity_by_category.(csv|png)`
  - `evidence/chart_danceability_vs_energy.(csv|png)`

KPIs:

```sql
SELECT a.category, AVG(f.popularity) AS avg_popularity
FROM fact_track_award f
JOIN dim_award a ON a.award_key = f.award_key
GROUP BY a.category
ORDER BY avg_popularity DESC;
```

```sql
SELECT award_year, COUNT(*) AS winners
FROM dim_award
WHERE winner = TRUE
GROUP BY award_year
ORDER BY award_year;
```

```sql
SELECT ar.artist_name, AVG(f.popularity) AS avg_popularity
FROM fact_track_award f
JOIN dim_track t ON t.track_key = f.track_key
JOIN dim_artist ar ON ar.artist_key = t.artist_key
GROUP BY ar.artist_name
ORDER BY avg_popularity DESC
LIMIT 10;
```

Gráficos:

```sql
SELECT award_year, COUNT(*) AS winners
FROM dim_award
WHERE winner = TRUE
GROUP BY award_year
ORDER BY award_year;
```

```sql
SELECT a.award_year, AVG(f.popularity) AS avg_popularity
FROM fact_track_award f
JOIN dim_award a ON a.award_key = f.award_key
GROUP BY a.award_year
ORDER BY a.award_year;
```

```sql
SELECT t.track_name, ar.artist_name, f.danceability, f.energy, f.popularity
FROM fact_track_award f
JOIN dim_track t ON t.track_key = f.track_key
JOIN dim_artist ar ON ar.artist_key = t.artist_key
ORDER BY f.popularity DESC;
```

## Trabajo colaborativo “tipo Google Docs”

GitHub no edita “en vivo” como Google Docs por defecto, pero pueden acercarse mucho con:

- GitHub Codespaces (VS Code en el navegador) + VS Code Live Share para sesiones simultáneas.
- Pull Requests para integrar cambios (revisión y CI automático).

Recomendación para 3 personas:

- `main` protegido: merge solo vía PR, con CI verde obligatorio.
- 1 aprobación mínima por PR.
- Issues para dividir el trabajo y asignaciones claras.
