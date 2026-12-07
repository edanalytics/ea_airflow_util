import json
import os
import sys
import time

from airflow.sdk import task
from airflow.sdk.exceptions import AirflowFailException

_DEBUG_LOG_PATHS = (
    "/home/jbortell/git/edanalytics/stadium_south_carolina/.cursor/debug-c02cce.log",
    os.path.join(os.environ.get("AIRFLOW_HOME", "/home/airflow/airflow"), ".cursor/debug-c02cce.log"),
)


def _agent_debug_log(
    message: str,
    data: dict,
    *,
    hypothesis_id: str,
    location: str,
    run_id: str = "post-fix-2",
) -> None:
    # #region agent log
    payload = {
        "sessionId": "c02cce",
        "runId": run_id,
        "hypothesisId": hypothesis_id,
        "location": location,
        "message": message,
        "data": data,
        "timestamp": int(time.time() * 1000),
    }
    line = json.dumps(payload) + "\n"
    for path in _DEBUG_LOG_PATHS:
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "a", encoding="utf-8") as f:
                f.write(line)
            break
        except OSError:
            continue
    print(f"AGENT_DEBUG {line.strip()}", flush=True)
    # #endregion


def _normalize_snowflake_cache_env() -> dict:
    """
    gosnowflake reads SF_TEMPORARY_CREDENTIAL_CACHE_DIR literally (no shell expansion).
    When it is set but invalid, the driver does not fall back to $HOME/.cache/snowflake.
    Must run before any dbt / snowflake import (gosnowflake init is at first import).
    """
    report: dict = {"HOME": os.environ.get("HOME")}
    raw = os.environ.get("SF_TEMPORARY_CREDENTIAL_CACHE_DIR")
    report["raw"] = raw
    if not raw:
        return report

    expanded = os.path.expandvars(os.path.expanduser(raw))
    report["expanded"] = expanded

    target = expanded
    try:
        os.makedirs(target, mode=0o700, exist_ok=True)
    except OSError as exc:
        report["mkdir_error"] = str(exc)
        target = None

    if target and os.path.isdir(target):
        os.environ["SF_TEMPORARY_CREDENTIAL_CACHE_DIR"] = target
        report["action"] = "set_expanded_path"
    else:
        # Unset broken value so gosnowflake can use $HOME/.cache/snowflake.
        os.environ.pop("SF_TEMPORARY_CREDENTIAL_CACHE_DIR", None)
        report["action"] = "unset_invalid"

    report["after"] = os.environ.get("SF_TEMPORARY_CREDENTIAL_CACHE_DIR")
    return report


# Normalize before dbt/snowflake can be imported anywhere in this worker process.
_module_normalize = _normalize_snowflake_cache_env()
_agent_debug_log(
    "ea_dbt module import",
    {**_module_normalize, "dbt_already_imported": "dbt" in sys.modules},
    hypothesis_id="J",
    location="ea_dbt.py:module",
)


@task
def dbt_task(
    cmd: str | list[str],
    project_dir: str,
    profiles_dir: str,
    target: str,
    select: str | list[str] = "*",
    vars: dict | None = None,
) -> None:
    if isinstance(cmd, str):
        cmd = [cmd]

    task_normalize = _normalize_snowflake_cache_env()
    _agent_debug_log(
        "dbt_task before dbt import",
        {
            **task_normalize,
            "dbt_already_imported": "dbt" in sys.modules,
            "gosnowflake_imported": _gosnowflake_loaded(),
        },
        hypothesis_id="J",
        location="ea_dbt.py:dbt_task:pre_import",
    )

    from dbt.cli.main import dbtRunner, dbtRunnerResult

    _agent_debug_log(
        "dbt_task after dbt import",
        {
            "SF_TEMPORARY_CREDENTIAL_CACHE_DIR": os.environ.get(
                "SF_TEMPORARY_CREDENTIAL_CACHE_DIR"
            ),
            "gosnowflake_imported": _gosnowflake_loaded(),
        },
        hypothesis_id="J",
        location="ea_dbt.py:dbt_task:post_import",
    )

    runner = dbtRunner()
    result: dbtRunnerResult = runner.invoke(
        cmd,
        project_dir=project_dir,
        profiles_dir=profiles_dir,
        target=target,
        select=select,
        vars=vars or {},
    )

    _agent_debug_log(
        "dbt_task invoke finished",
        {
            "success": result.success,
            "exception_type": type(result.exception).__name__ if result.exception else None,
        },
        hypothesis_id="B",
        location="ea_dbt.py:dbt_task:post_invoke",
    )

    if not result.success:
        raise AirflowFailException() from result.exception


def _gosnowflake_loaded() -> bool:
    for name in sys.modules:
        if "gosnowflake" in name or name in ("snowflake.connector", "snowflake.connector.connection"):
            return True
    return False