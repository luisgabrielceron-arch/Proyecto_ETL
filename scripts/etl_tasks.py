from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict

import matplotlib
import pandas as pd
import psycopg2
from pandas.api.types import is_numeric_dtype

from include.etl.config import get_warehouse_db_config
from include.etl.pipeline import (
    extract_grammys_from_db,
    extract_spotify_csv,
    load_csv_to_gdrive,
    load_grammys_csv_to_source_db,
    load_to_warehouse,
    transform_merge,
    write_dataframe_csv,
)


def extract_spotify_to_transformed(**context: Any) -> str:
    raw_path = "/opt/airflow/data/raw/spotify_dataset.csv"
    output_path = "/opt/airflow/data/transformed/spotify_clean.csv"
    df = extract_spotify_csv(raw_path)
    return write_dataframe_csv(df, output_path=output_path)


def load_grammys_csv_to_source(**context: Any) -> Dict[str, int]:
    raw_path = "/opt/airflow/data/raw/the_grammy_awards.csv"
    return load_grammys_csv_to_source_db(raw_path)


def extract_grammys_to_transformed(**context: Any) -> str:
    output_path = "/opt/airflow/data/transformed/grammys_extracted.csv"
    df = extract_grammys_from_db()
    return write_dataframe_csv(df, output_path=output_path)


def transform_merge_to_csv(**context: Any) -> str:
    ti = context["ti"]
    spotify_csv_path = ti.xcom_pull(task_ids="extract_spotify")
    grammys_csv_path = ti.xcom_pull(task_ids="extract_grammys")

    spotify_df = pd.read_csv(spotify_csv_path)
    grammys_df = pd.read_csv(grammys_csv_path)
    merged_df = transform_merge(spotify_df=spotify_df, grammys_df=grammys_df)

    output_path = "/opt/airflow/data/transformed/spotify_grammys_merged.csv"
    return write_dataframe_csv(merged_df, output_path=output_path)


def validate_spotify(**context: Any) -> Dict[str, Any]:
    ti = context["ti"]
    spotify_csv_path = ti.xcom_pull(task_ids="extract_spotify")
    df = pd.read_csv(spotify_csv_path)

    required = {"track_name", "artist", "release_date", "popularity", "danceability", "energy"}
    missing = sorted(required - set(df.columns))
    if missing:
        raise ValueError(f"Spotify no contiene columnas requeridas: {missing}")
    if df.empty:
        raise ValueError("Spotify quedó vacío después de la extracción/limpieza.")

    dup_count = int(df.duplicated(subset=["track_name", "artist"]).sum())
    if dup_count > 0:
        raise ValueError(f"Spotify contiene duplicados por (track_name, artist): {dup_count}")

    for col in ["popularity", "danceability", "energy"]:
        if not is_numeric_dtype(df[col]):
            raise ValueError(f"Spotify columna no numérica: {col}")

    invalid_popularity = int(((df["popularity"] < 0) | (df["popularity"] > 100)).sum())
    if invalid_popularity > 0:
        raise ValueError(f"Spotify 'popularity' fuera de rango [0,100]: {invalid_popularity}")

    invalid_danceability = int(((df["danceability"] < 0) | (df["danceability"] > 1)).sum())
    if invalid_danceability > 0:
        raise ValueError(f"Spotify 'danceability' fuera de rango [0,1]: {invalid_danceability}")

    invalid_energy = int(((df["energy"] < 0) | (df["energy"] > 1)).sum())
    if invalid_energy > 0:
        raise ValueError(f"Spotify 'energy' fuera de rango [0,1]: {invalid_energy}")

    return {"rows": int(df.shape[0]), "cols": int(df.shape[1]), "duplicates": dup_count}


def validate_grammys(**context: Any) -> Dict[str, Any]:
    ti = context["ti"]
    grammys_csv_path = ti.xcom_pull(task_ids="extract_grammys")
    df = pd.read_csv(grammys_csv_path)

    required = {"award_year", "category", "nominee"}
    missing = sorted(required - set(df.columns))
    if missing:
        raise ValueError(f"Grammys no contiene columnas requeridas: {missing}")
    if df.empty:
        raise ValueError("Grammys quedó vacío después de extraer desde la DB fuente.")

    df["award_year"] = pd.to_numeric(df["award_year"], errors="coerce")
    if df["award_year"].isna().any():
        raise ValueError("Grammys contiene award_year inválidos (NaN).")

    current_year = int(pd.Timestamp.utcnow().year)
    invalid_years = int(((df["award_year"] < 1950) | (df["award_year"] > current_year + 1)).sum())
    if invalid_years > 0:
        raise ValueError(f"Grammys contiene award_year fuera de rango [1950,{current_year + 1}]: {invalid_years}")

    dup_count = int(df.duplicated(subset=["award_year", "category", "nominee"]).sum())
    if dup_count > 0:
        raise ValueError(f"Grammys contiene duplicados por (award_year, category, nominee): {dup_count}")

    return {"rows": int(df.shape[0]), "cols": int(df.shape[1]), "duplicates": dup_count}


def validate_merged(**context: Any) -> Dict[str, Any]:
    ti = context["ti"]
    merged_csv_path = ti.xcom_pull(task_ids="transform_merge")
    df = pd.read_csv(merged_csv_path)

    required = {"track_name", "artist", "popularity", "danceability", "energy"}
    missing = sorted(required - set(df.columns))
    if missing:
        raise ValueError(f"Merge no contiene columnas requeridas: {missing}")
    if df.empty:
        raise ValueError("El dataset mergeado quedó vacío.")

    award_cols = {"award_year", "category", "nominee", "winner"}
    available_award_cols = award_cols.intersection(df.columns)
    match_rate = None
    if "award_year" in available_award_cols:
        match_rate = float(df["award_year"].notna().mean())
        if int(df["award_year"].notna().sum()) == 0:
            raise ValueError(
                "El merge no generó coincidencias con Grammys (award_year es NULL en todas las filas)."
            )

    invalid_popularity = int(((df["popularity"] < 0) | (df["popularity"] > 100)).sum())
    if invalid_popularity > 0:
        raise ValueError(f"Merge 'popularity' fuera de rango [0,100]: {invalid_popularity}")

    invalid_danceability = int(((df["danceability"] < 0) | (df["danceability"] > 1)).sum())
    if invalid_danceability > 0:
        raise ValueError(f"Merge 'danceability' fuera de rango [0,1]: {invalid_danceability}")

    invalid_energy = int(((df["energy"] < 0) | (df["energy"] > 1)).sum())
    if invalid_energy > 0:
        raise ValueError(f"Merge 'energy' fuera de rango [0,1]: {invalid_energy}")

    dup_cols = ["track_name", "artist"]
    if {"award_year", "category", "nominee"}.issubset(df.columns):
        dup_cols = ["track_name", "artist", "award_year", "category", "nominee"]
    dup_count = int(df.duplicated(subset=dup_cols).sum())
    if dup_count > 0:
        raise ValueError(f"Merge contiene duplicados por {dup_cols}: {dup_count}")

    return {
        "rows": int(df.shape[0]),
        "cols": int(df.shape[1]),
        "award_cols_present": sorted(available_award_cols),
        "match_rate": match_rate,
        "duplicates": dup_count,
    }


def upload_merged_to_gdrive(**context: Any) -> Dict[str, str]:
    ti = context["ti"]
    merged_csv_path = ti.xcom_pull(task_ids="transform_merge")
    filename = Path(merged_csv_path).name
    return load_csv_to_gdrive(local_csv_path=merged_csv_path, filename=filename)


def load_merged_to_dw(**context: Any) -> Dict[str, int]:
    ti = context["ti"]
    merged_csv_path = ti.xcom_pull(task_ids="transform_merge")
    df = pd.read_csv(merged_csv_path)
    return load_to_warehouse(df)


def generate_dashboard_evidence(**context: Any) -> Dict[str, Any]:
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    output_dir = Path("/opt/airflow/evidence")
    output_dir.mkdir(parents=True, exist_ok=True)

    cfg = get_warehouse_db_config()
    with psycopg2.connect(cfg.dsn) as conn:
        facts_count = int(pd.read_sql_query("SELECT COUNT(*) AS facts FROM fact_track_award;", conn)["facts"][0])
        artists_count = int(pd.read_sql_query("SELECT COUNT(*) AS artists FROM dim_artist;", conn)["artists"][0])
        awards_df = pd.read_sql_query(
            "SELECT COUNT(*) AS awards, SUM(CASE WHEN winner THEN 1 ELSE 0 END) AS winners FROM dim_award;",
            conn,
        )
        awards_count = int(awards_df["awards"][0])
        winners_count = int(awards_df["winners"][0]) if pd.notna(awards_df["winners"][0]) else 0

        kpis = {
            "facts": facts_count,
            "artists": artists_count,
            "awards": awards_count,
            "winners": winners_count,
        }

        (output_dir / "kpis.json").write_text(json.dumps(kpis, indent=2), encoding="utf-8")

        winners_by_year = pd.read_sql_query(
            """
            SELECT award_year, COUNT(*) AS winners
            FROM dim_award
            WHERE winner = TRUE
            GROUP BY award_year
            ORDER BY award_year;
            """,
            conn,
        )
        winners_by_year.to_csv(output_dir / "chart_winners_by_year.csv", index=False)

        avg_popularity_by_category = pd.read_sql_query(
            """
            SELECT a.category, AVG(f.popularity) AS avg_popularity
            FROM fact_track_award f
            JOIN dim_award a ON a.award_key = f.award_key
            GROUP BY a.category
            ORDER BY avg_popularity DESC;
            """,
            conn,
        )
        avg_popularity_by_category.to_csv(output_dir / "chart_avg_popularity_by_category.csv", index=False)

        scatter_df = pd.read_sql_query(
            """
            SELECT f.danceability, f.energy, f.popularity
            FROM fact_track_award f
            WHERE f.danceability IS NOT NULL AND f.energy IS NOT NULL;
            """,
            conn,
        )
        scatter_df.to_csv(output_dir / "chart_danceability_vs_energy.csv", index=False)

    fig, ax = plt.subplots(figsize=(8, 4))
    ax.plot(winners_by_year["award_year"], winners_by_year["winners"])
    ax.set_title("Ganadores por año")
    ax.set_xlabel("Año")
    ax.set_ylabel("Ganadores")
    fig.tight_layout()
    fig.savefig(output_dir / "chart_winners_by_year.png", dpi=160)
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(9, 5))
    top = avg_popularity_by_category.head(12)
    ax.barh(top["category"], top["avg_popularity"])
    ax.invert_yaxis()
    ax.set_title("Popularidad promedio por categoría (Top 12)")
    ax.set_xlabel("Popularidad promedio")
    fig.tight_layout()
    fig.savefig(output_dir / "chart_avg_popularity_by_category.png", dpi=160)
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(6, 5))
    ax.scatter(scatter_df["danceability"], scatter_df["energy"], s=12, alpha=0.6)
    ax.set_title("Danceability vs Energy")
    ax.set_xlabel("Danceability")
    ax.set_ylabel("Energy")
    fig.tight_layout()
    fig.savefig(output_dir / "chart_danceability_vs_energy.png", dpi=160)
    plt.close(fig)

    return {"output_dir": str(output_dir), "kpis": kpis}
