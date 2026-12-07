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
    run_id: str = "post-fix-3",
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


def _default_snowflake_cache_dir() -> str | None:
    home = os.environ.get("HOME")
    if not home:
        return None
    return os.path.join(home, ".cache", "snowflake")


def _normalize_snowflake_cache_env() -> dict:
    """
    gosnowflake reads SF_TEMPORARY_CREDENTIAL_CACHE_DIR literally (no shell expansion).
    When it is set but invalid, the driver does not fall back to $HOME/.cache/snowflake.
    Must run before any dbt / snowflake import (gosnowflake init is at first import).
    """
    report: dict = {"HOME": os.environ.get("HOME")}
    raw = os.environ.get("SF_TEMPORARY_CREDENTIAL_CACHE_DIR")
    report["raw"] = raw

    target: str | None = None
    if raw:
        target = os.path.expandvars(os.path.expanduser(raw))
        report["expanded"] = target
    else:
        target = _default_snowflake_cache_dir()
        report["default_from_home"] = target

    if not target:
        report["action"] = "no_cache_dir_resolved"
        report["after"] = None
        return report

    try:
        os.makedirs(target, mode=0o700, exist_ok=True)
    except OSError as exc:
        report["mkdir_error"] = str(exc)
        fallback = _default_snowflake_cache_dir()
        if fallback and fallback != target:
            target = fallback
            report["fallback"] = fallback
            try:
                os.makedirs(target, mode=0o700, exist_ok=True)
            except OSError as exc2:
                report["fallback_mkdir_error"] = str(exc2)
                os.environ.pop("SF_TEMPORARY_CREDENTIAL_CACHE_DIR", None)
                report["action"] = "unset_unusable"
                report["after"] = None
                return report
        else:
            os.environ.pop("SF_TEMPORARY_CREDENTIAL_CACHE_DIR", None)
            report["action"] = "unset_unusable"
            report["after"] = None
            return report

    if os.path.isdir(target):
        os.environ["SF_TEMPORARY_CREDENTIAL_CACHE_DIR"] = target
        report["action"] = "set_absolute_path"
        report["cache_stat"] = _path_stat_summary(target)
    else:
        os.environ.pop("SF_TEMPORARY_CREDENTIAL_CACHE_DIR", None)
        report["action"] = "unset_not_a_dir"

    report["after"] = os.environ.get("SF_TEMPORARY_CREDENTIAL_CACHE_DIR")
    return report


def _path_stat_summary(path: str) -> str:
    try:
        st = os.stat(path)
    except OSError as exc:
        return f"missing_or_error:{exc}"
    kind = "dir" if os.path.isdir(path) else "not_dir"
    return f"{kind},mode={oct(st.st_mode & 0o777)}"


def _gosnowflake_loaded() -> bool:
    for name in sys.modules:
        if "gosnowflake" in name or name in (
            "snowflake.connector",
            "snowflake.connector.connection",
        ):
            return True
    return False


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
        hypothesis_id="K",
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
        hypothesis_id="K",
        location="ea_dbt.py:dbt_task:post_import",
    )

    runner = dbtRunner()
    result: dbtRunnerResult | None = None
    invoke_error: BaseException | None = None
    try:
        result = runner.invoke(
            cmd,
            project_dir=project_dir,
            profiles_dir=profiles_dir,
            target=target,
            select=select,
            vars=vars or {},
        )
    except BaseException as exc:  # noqa: BLE001
        invoke_error = exc
        raise
    finally:
        _agent_debug_log(
            "dbt_task invoke finished",
            {
                "success": result.success if result is not None else None,
                "invoke_error": type(invoke_error).__name__ if invoke_error else None,
                "exception_type": (
                    type(result.exception).__name__
                    if result and result.exception
                    else None
                ),
                "SF_TEMPORARY_CREDENTIAL_CACHE_DIR": os.environ.get(
                    "SF_TEMPORARY_CREDENTIAL_CACHE_DIR"
                ),
            },
            hypothesis_id="B",
            location="ea_dbt.py:dbt_task:post_invoke",
        )

    if result is not None and not result.success:
        raise AirflowFailException() from result.exception