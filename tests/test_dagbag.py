import os
import sys
from pathlib import Path

import pytest

if sys.platform.startswith("win"):
    pytest.skip("Airflow no soporta Windows nativamente; el parseo del DAG se valida en CI (Linux).", allow_module_level=True)


def test_dagbag_imports_cleanly():
    airflow_home = Path.cwd() / ".airflow_home"
    airflow_home.mkdir(parents=True, exist_ok=True)
    os.environ["AIRFLOW_HOME"] = str(airflow_home)
    os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = (
        f"sqlite:////{(airflow_home / 'airflow.db').as_posix()}"
    )
    os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "false"

    from airflow.models import DagBag

    dagbag = DagBag(dag_folder="dags", include_examples=False)
    assert dagbag.import_errors == {}
    assert "spotify_grammys_etl" in dagbag.dags
