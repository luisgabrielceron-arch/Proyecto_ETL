from __future__ import annotations

import base64
import os
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Optional


@dataclass(frozen=True)
class PostgresConfig:
    host: str
    port: int
    dbname: str
    user: str
    password: str

    @property
    def dsn(self) -> str:
        return (
            f"host={self.host} port={self.port} dbname={self.dbname} "
            f"user={self.user} password={self.password}"
        )


@dataclass(frozen=True)
class GDriveConfig:
    enabled: bool
    folder_id: Optional[str]
    service_account_json_b64: Optional[str]


def _require_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Falta variable de entorno requerida: {name}")
    return value


def get_source_db_config() -> PostgresConfig:
    return PostgresConfig(
        host=_require_env("SOURCE_DB_HOST"),
        port=int(_require_env("SOURCE_DB_PORT")),
        dbname=_require_env("SOURCE_DB_NAME"),
        user=_require_env("SOURCE_DB_USER"),
        password=_require_env("SOURCE_DB_PASSWORD"),
    )


def get_warehouse_db_config() -> PostgresConfig:
    return PostgresConfig(
        host=_require_env("WAREHOUSE_DB_HOST"),
        port=int(_require_env("WAREHOUSE_DB_PORT")),
        dbname=_require_env("WAREHOUSE_DB_NAME"),
        user=_require_env("WAREHOUSE_DB_USER"),
        password=_require_env("WAREHOUSE_DB_PASSWORD"),
    )


def get_gdrive_config() -> GDriveConfig:
    enabled_raw = os.getenv("GDRIVE_ENABLED", "false").strip().lower()
    enabled = enabled_raw in {"1", "true", "yes", "y"}
    return GDriveConfig(
        enabled=enabled,
        folder_id=os.getenv("GDRIVE_FOLDER_ID") or None,
        service_account_json_b64=os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON_B64") or None,
    )


def write_service_account_json_to_tempfile(service_account_json_b64: str) -> Path:
    data = base64.b64decode(service_account_json_b64.encode("utf-8"))
    tmp = NamedTemporaryFile(prefix="gsa_", suffix=".json", delete=False)
    tmp.write(data)
    tmp.flush()
    tmp.close()
    return Path(tmp.name)
