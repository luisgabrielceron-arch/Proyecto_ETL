# IMPLEMENTATION STATUS

Este seguimiento contrasta el proyecto con los requisitos del workshop ETL con Airflow. El contenido del taller (ETL_Workshop-2.pdf) se usa como referencia general y se valida contra los artefactos presentes en el repo.

## Estado por funcionalidad

| Funcionalidad | Estado | Observaciones | Archivos/Operadores/Tablas |
|---|---|---|---|
| Extracción Spotify desde CSV | Implementado | Lectura directa del CSV y limpieza básica. Se guarda copia limpia en `data/transformed/spotify_clean.csv`. | DAG: [spotify_grammys_etl.py](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/dags/spotify_grammys_etl.py). Operador: `PythonOperator` task_id=`extract_spotify`. Callable: [extract_spotify_to_transformed](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/scripts/etl_tasks.py#L15). Lógica: [extract_spotify_csv](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/include/etl/pipeline.py#L22). |
| Carga Grammys CSV → DB fuente | Implementado | Carga/upsert del CSV a `source_db.grammys_awards` con `UNIQUE (award_year, category, nominee)`. Crea tabla si no existe. | Operador: `PythonOperator` task_id=`load_grammys`. Callable: [load_grammys_csv_to_source](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/scripts/etl_tasks.py#L22). Lógica: [load_grammys_csv_to_source_db](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/include/etl/pipeline.py#L78). DDL: [00_bootstrap_databases.sql](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/sql/init/00_bootstrap_databases.sql). |
| Extracción Grammys desde DB | Implementado | Lectura de `grammys_awards` en `source_db` y copia intermedia a `data/transformed/grammys_extracted.csv`. | Operador: `PythonOperator` task_id=`extract_grammys`. Callable: [extract_grammys_to_transformed](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/scripts/etl_tasks.py#L28). Lógica: [extract_grammys_from_db](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/include/etl/pipeline.py#L38). |
| Transformación y merge | Implementado | Normalización de columnas y join por `(track_name, artist)` ↔ `(nominee, artist)` con llaves normalizadas (`casefold`). Se escribe `data/transformed/spotify_grammys_merged.csv`. | Operador: `PythonOperator` task_id=`transform_merge`. Callable: [transform_merge_to_csv](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/scripts/etl_tasks.py#L40). Lógica: [transform_merge](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/include/etl/pipeline.py#L62). |
| Carga a Google Drive (CSV) | Implementado | Subida del CSV mergeado con Service Account. Control por env: `GDRIVE_ENABLED`, `GDRIVE_FOLDER_ID`, `GOOGLE_SERVICE_ACCOUNT_JSON_B64`. | Operador: `PythonOperator` task_id=`upload_gdrive`. Callable: [upload_merged_to_gdrive](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/scripts/etl_tasks.py#L54). Lógica: [load_csv_to_gdrive](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/include/etl/pipeline.py#L219). |
| Carga al Data Warehouse (star schema) | Implementado | Modelo estrella con `dim_artist`, `dim_track`, `dim_award`, `fact_track_award`. Upserts y llaves únicas para evitar duplicados. | Operador: `PythonOperator` task_id=`load_dw`. Callable: [load_merged_to_dw](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/scripts/etl_tasks.py#L60). Lógica: [load_to_warehouse](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/include/etl/pipeline.py#L133). DDL: [00_bootstrap_databases.sql](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/sql/init/00_bootstrap_databases.sql). |
| DAG de Airflow con dependencias | Implementado | Grafo: `extract_spotify → validate_spotify → transform_merge`; `load_grammys → extract_grammys → validate_grammys → transform_merge`; `transform_merge → validate_merged → [upload_gdrive, load_dw]`. | DAG: [spotify_grammys_etl.py](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/dags/spotify_grammys_etl.py). Operadores: `PythonOperator`. |
| Controles de calidad (validaciones) | Implementado | Validaciones mínimas de esquema y no-vacío para Spotify/Grammys/Merge. | Callables: [validate_spotify](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/scripts/etl_tasks.py#L50), [validate_grammys](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/scripts/etl_tasks.py#L65), [validate_merged](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/scripts/etl_tasks.py#L80). |
| Dashboard (3 KPIs + 3 gráficos conectados al DW) | Implementado | Metabase disponible y, adicionalmente, evidencia automática generada por el DAG en `evidence/` (KPIs + CSVs + PNGs). | Docker: [docker-compose.yaml](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/docker-compose.yaml). DAG: [spotify_grammys_etl.py](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/dags/spotify_grammys_etl.py). Evidencia: [evidence](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/evidence). |
| SQL analítico (KPIs + gráficos) | Implementado | Queries listas para reutilizar en el dashboard, centralizadas en un archivo. | [dashboard_queries.sql](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/sql/analytics/dashboard_queries.sql). |
| Documentación (README, diagramas, justificaciones) | Parcial | README con Quickstart, dependencias de DAG, diagramas (arquitectura + modelo estrella) y guía de dashboard. Falta ampliar justificación del diseño y evidencia final (capturas/links). | [README.md](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/README.md). |
| CI en PR (lint + tests + parseo del DAG) | Implementado | GitHub Actions con Ruff y Pytest; parseo del DAG validado en Linux (Windows salta el test por soporte limitado). | Workflow: [.github/workflows/ci.yml](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/.github/workflows/ci.yml). Tests: [tests](file:///c:/Users/LENOVO/OneDrive/Documentos/ETL/Workshop-2/tests). |

## Entradas y salidas esperadas

- `data/raw/spotify_dataset.csv`
- `data/raw/the_grammy_awards.csv`
- Intermedios (depuración): `data/transformed/spotify_clean.csv`, `data/transformed/grammys_extracted.csv`
- Resultado: `data/transformed/spotify_grammys_merged.csv` y subida opcional a Google Drive

## Próximos pasos

- Todo lo “implementable en repo” ya está cubierto (ETL, DW, validaciones, queries y generación automática de evidencia en `evidence/`).
- Checklist de cierre (acciones manuales externas al repo):
  - Ejecutar el DAG `spotify_grammys_etl` y verificar que se generen archivos en `evidence/` (KPIs + CSVs + PNGs).
  - Opcional: abrir Metabase, conectar `warehouse_db` y crear las 3 tarjetas KPI + 3 gráficos, luego exportar capturas.
  - Configurar GitHub Secrets para credenciales (DB y/o Google Drive) si se usará CI/CD con datos reales.
  - Opcional: incorporar dbt solo si el workshop lo exige explícitamente.
