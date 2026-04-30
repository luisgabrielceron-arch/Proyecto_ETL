from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, Tuple

import pandas as pd
import psycopg2
from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload

from include.etl.config import (
    get_gdrive_config,
    get_source_db_config,
    get_warehouse_db_config,
    write_service_account_json_to_tempfile,
)


def _normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df.columns = [str(c).strip().lower().replace(" ", "_") for c in df.columns]
    return df


def _bool_from_any(value: Any) -> bool:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return False
    if isinstance(value, bool):
        return value
    raw = str(value).strip().lower()
    return raw in {"1", "true", "t", "yes", "y", "winner", "won"}


def extract_spotify_csv(csv_path: str) -> pd.DataFrame:
    df = _normalize_columns(pd.read_csv(csv_path))

    if "artist" not in df.columns and "artists" in df.columns:
        df = df.rename(columns={"artists": "artist"})
    if "track_name" not in df.columns and "track" in df.columns:
        df = df.rename(columns={"track": "track_name"})

    expected_cols = {"track_name", "artist", "release_date", "popularity", "danceability", "energy"}
    missing = expected_cols - set(df.columns)
    if missing:
        raise ValueError(f"Spotify CSV no contiene columnas requeridas: {sorted(missing)}")

    df["artist"] = df["artist"].astype(str).str.strip()
    df["track_name"] = df["track_name"].astype(str).str.strip()
    df["release_date"] = pd.to_datetime(df["release_date"], errors="coerce").dt.date
    df["popularity"] = pd.to_numeric(df["popularity"], errors="coerce")
    df["danceability"] = pd.to_numeric(df["danceability"], errors="coerce")
    df["energy"] = pd.to_numeric(df["energy"], errors="coerce")
    return df


def load_grammys_csv_to_source_db(csv_path: str) -> Dict[str, int]:
    df = _normalize_columns(pd.read_csv(csv_path))

    year_col = "award_year" if "award_year" in df.columns else "year" if "year" in df.columns else None
    nominee_col = "nominee" if "nominee" in df.columns else "title" if "title" in df.columns else None
    category_col = "category" if "category" in df.columns else None
    artist_col = (
        "artist"
        if "artist" in df.columns
        else "performer"
        if "performer" in df.columns
        else "artist_name"
        if "artist_name" in df.columns
        else None
    )
    winner_col = "winner" if "winner" in df.columns else None

    required_missing = [c for c in [year_col, category_col, nominee_col] if c is None]
    if required_missing:
        raise ValueError("Grammys CSV no contiene columnas mínimas (year/category/nominee).")

    cfg = get_source_db_config()
    inserted = 0
    with psycopg2.connect(cfg.dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS grammys_awards (
              award_id SERIAL PRIMARY KEY,
              award_year INT NOT NULL,
              category TEXT NOT NULL,
              nominee TEXT NOT NULL,
              artist TEXT,
              winner BOOLEAN NOT NULL DEFAULT FALSE,
              UNIQUE (award_year, category, nominee)
            );
            """
        )

        rows: Iterable[Tuple[int, str, str, str, bool]] = (
            (
                int(row[year_col]),  # type: ignore[index]
                str(row[category_col]).strip(),  # type: ignore[index]
                str(row[nominee_col]).strip(),  # type: ignore[index]
                str(row[artist_col]).strip() if artist_col and pd.notna(row[artist_col]) else "",  # type: ignore[index]
                _bool_from_any(row[winner_col]) if winner_col else False,  # type: ignore[index]
            )
            for row in df.to_dict(orient="records")
            if pd.notna(row[year_col]) and pd.notna(row[category_col]) and pd.notna(row[nominee_col])  # type: ignore[index]
        )

        cur.executemany(
            """
            INSERT INTO grammys_awards (award_year, category, nominee, artist, winner)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (award_year, category, nominee) DO UPDATE SET
              artist = EXCLUDED.artist,
              winner = EXCLUDED.winner
            """,
            list(rows),
        )
        inserted = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        conn.commit()

    return {"rows_upserted": inserted}


def extract_grammys_from_db() -> pd.DataFrame:
    cfg = get_source_db_config()
    with psycopg2.connect(cfg.dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT award_year, category, nominee, artist, winner
            FROM grammys_awards
            """
        )
        rows = cur.fetchall()
        columns = [desc[0] for desc in cur.description]

    df = pd.DataFrame(rows, columns=columns)
    if df.empty:
        return df

    df["artist"] = df["artist"].fillna("").astype(str).str.strip()
    df["category"] = df["category"].astype(str).str.strip()
    df["nominee"] = df["nominee"].astype(str).str.strip()
    df["award_year"] = pd.to_numeric(df["award_year"], errors="coerce").astype("Int64")
    df["winner"] = df["winner"].astype(bool)
    return df


def transform_merge(spotify_df: pd.DataFrame, grammys_df: pd.DataFrame) -> pd.DataFrame:
    if grammys_df.empty:
        merged = spotify_df.copy()
        merged["award_year"] = pd.NA
        merged["category"] = pd.NA
        merged["nominee"] = pd.NA
        merged["winner"] = pd.NA
        merged["etl_loaded_at_utc"] = datetime.now(timezone.utc).isoformat()
        return merged

    spotify_df = spotify_df.copy()
    grammys_df = grammys_df.copy()
    spotify_df["track_name_norm"] = spotify_df["track_name"].astype(str).str.strip().str.casefold()
    spotify_df["artist_norm"] = spotify_df["artist"].astype(str).str.strip().str.casefold()
    grammys_df["nominee_norm"] = grammys_df["nominee"].astype(str).str.strip().str.casefold()
    grammys_df["artist_norm"] = grammys_df["artist"].fillna("").astype(str).str.strip().str.casefold()

    merged = spotify_df.merge(
        grammys_df,
        how="left",
        left_on=["track_name_norm", "artist_norm"],
        right_on=["nominee_norm", "artist_norm"],
        suffixes=("", "_grammys"),
    )
    merged = merged.drop(columns=["track_name_norm", "artist_norm", "nominee_norm"], errors="ignore")
    merged["etl_loaded_at_utc"] = datetime.now(timezone.utc).isoformat()
    return merged


def _upsert_dim_artist(cur: Any, artist_name: str) -> int:
    cur.execute(
        """
        INSERT INTO dim_artist (artist_name)
        VALUES (%s)
        ON CONFLICT (artist_name) DO UPDATE SET artist_name = EXCLUDED.artist_name
        RETURNING artist_key
        """,
        (artist_name,),
    )
    return int(cur.fetchone()[0])


def _upsert_dim_track(cur: Any, track_name: str, artist_key: int) -> int:
    cur.execute(
        """
        INSERT INTO dim_track (track_name, artist_key)
        VALUES (%s, %s)
        ON CONFLICT (track_name, artist_key) DO UPDATE SET track_name = EXCLUDED.track_name
        RETURNING track_key
        """,
        (track_name, artist_key),
    )
    return int(cur.fetchone()[0])


def _upsert_dim_award(
    cur: Any,
    award_year: int | None,
    category: str | None,
    nominee: str | None,
    artist_name: str | None,
    winner: bool | None,
) -> int | None:
    if award_year is None or category is None or nominee is None:
        return None

    cur.execute(
        """
        INSERT INTO dim_award (award_year, category, nominee, artist_name, winner)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (award_year, category, nominee) DO UPDATE SET
          artist_name = EXCLUDED.artist_name,
          winner = EXCLUDED.winner
        RETURNING award_key
        """,
        (award_year, category, nominee, artist_name, bool(winner) if winner is not None else False),
    )
    return int(cur.fetchone()[0])


def load_to_warehouse(merged_df: pd.DataFrame) -> Dict[str, int]:
    cfg = get_warehouse_db_config()

    artist_cache: Dict[str, int] = {}
    track_cache: Dict[Tuple[str, int], int] = {}
    award_cache: Dict[Tuple[int, str, str], int] = {}
    inserted_facts = 0

    with psycopg2.connect(cfg.dsn) as conn, conn.cursor() as cur:
        for row in merged_df.to_dict(orient="records"):
            artist_name = str(row.get("artist") or "").strip()
            if not artist_name:
                continue

            if artist_name not in artist_cache:
                artist_cache[artist_name] = _upsert_dim_artist(cur, artist_name)
            artist_key = artist_cache[artist_name]

            track_name = str(row.get("track_name") or "").strip()
            if not track_name:
                continue

            track_key_key = (track_name, artist_key)
            if track_key_key not in track_cache:
                track_cache[track_key_key] = _upsert_dim_track(cur, track_name, artist_key)
            track_key = track_cache[track_key_key]

            award_key: int | None = None
            award_year_val = row.get("award_year")
            category_val = row.get("category")
            nominee_val = row.get("nominee")

            if pd.notna(award_year_val) and pd.notna(category_val) and pd.notna(nominee_val):
                award_year = int(award_year_val)
                category = str(category_val).strip()
                nominee = str(nominee_val).strip()
                award_cache_key = (award_year, category, nominee)
                if award_cache_key not in award_cache:
                    new_award_key = _upsert_dim_award(
                        cur=cur,
                        award_year=award_year,
                        category=category,
                        nominee=nominee,
                        artist_name=artist_name,
                        winner=bool(row.get("winner")) if pd.notna(row.get("winner")) else None,
                    )
                    if new_award_key is not None:
                        award_cache[award_cache_key] = new_award_key
                award_key = award_cache.get(award_cache_key)

            if award_key is None:
                continue

            cur.execute(
                """
                INSERT INTO fact_track_award (track_key, award_key, popularity, danceability, energy)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (track_key, award_key) DO UPDATE SET
                  popularity = EXCLUDED.popularity,
                  danceability = EXCLUDED.danceability,
                  energy = EXCLUDED.energy,
                  load_ts = NOW()
                """,
                (
                    track_key,
                    award_key,
                    row.get("popularity"),
                    row.get("danceability"),
                    row.get("energy"),
                ),
            )
            inserted_facts += 1

        conn.commit()

    return {"artists": len(artist_cache), "tracks": len(track_cache), "facts_upserted": inserted_facts}


def _build_drive_service(service_account_json_path: Path):
    creds = service_account.Credentials.from_service_account_file(
        str(service_account_json_path),
        scopes=["https://www.googleapis.com/auth/drive.file"],
    )
    return build("drive", "v3", credentials=creds, cache_discovery=False)


def load_csv_to_gdrive(local_csv_path: str, filename: str) -> Dict[str, str]:
    cfg = get_gdrive_config()
    if not cfg.enabled:
        return {"status": "skipped", "reason": "GDRIVE_ENABLED=false"}
    if not cfg.folder_id:
        raise RuntimeError("GDRIVE_FOLDER_ID es requerido cuando GDRIVE_ENABLED=true")
    if not cfg.service_account_json_b64:
        raise RuntimeError("GOOGLE_SERVICE_ACCOUNT_JSON_B64 es requerido cuando GDRIVE_ENABLED=true")

    sa_path = write_service_account_json_to_tempfile(cfg.service_account_json_b64)
    try:
        service = _build_drive_service(sa_path)
        file_metadata: Dict[str, Any] = {"name": filename, "parents": [cfg.folder_id]}
        media = MediaFileUpload(local_csv_path, mimetype="text/csv", resumable=False)
        created = service.files().create(body=file_metadata, media_body=media, fields="id,webViewLink").execute()
        return {"status": "uploaded", "file_id": created["id"], "webViewLink": created.get("webViewLink", "")}
    finally:
        try:
            os.remove(sa_path)
        except OSError:
            pass


def write_merged_csv(merged_df: pd.DataFrame, output_path: str) -> str:
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    merged_df.to_csv(output_path, index=False)
    return output_path


def write_dataframe_csv(df: pd.DataFrame, output_path: str) -> str:
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(output_path, index=False)
    return output_path
