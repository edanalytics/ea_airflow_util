import json
import os
import time

from airflow.sdk import task
from airflow.sdk.exceptions import AirflowFailException

_DEBUG_LOG_PATHS = (
    "/home/jbortell/git/edanalytics/stadium_south_carolina/.cursor/debug-c02cce.log",
    os.path.join(os.environ.get("AIRFLOW_HOME", "/home/airflow/airflow"), ".cursor/debug-c02cce.log"),
)


def _path_stat_summary(path: str) -> str:
    try:
        st = os.stat(path)
    except OSError as exc:
        return f"missing_or_error:{exc}"
    kind = "dir" if os.path.isdir(path) else "not_dir"
    return f"{kind},mode={oct(st.st_mode & 0o777)}"


def _agent_debug_log(
    message: str,
    data: dict,
    *,
    hypothesis_id: str,
    location: str,
    run_id: str = "pre-fix",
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


@task
def dbt_task(
    cmd: str | list[str],
    project_dir: str,
    profiles_dir: str,
    target: str,
    select: str | list[str] = "*",
    vars: dict | None = None,
) -> None:
    import getpass
    import sys

    from dbt.cli.main import dbtRunner, dbtRunnerResult

    if isinstance(cmd, str):
        cmd = [cmd]

    try:
        import dbt

        dbt_version = getattr(dbt, "version", None) or getattr(dbt, "__version__", "unknown")
    except Exception as exc:  # noqa: BLE001
        dbt_version = f"import_failed:{exc}"

    cache_candidates = {
        "HOME": os.environ.get("HOME"),
        "XDG_CACHE_HOME": os.environ.get("XDG_CACHE_HOME"),
        "SF_TEMPORARY_CREDENTIAL_CACHE_DIR": os.environ.get(
            "SF_TEMPORARY_CREDENTIAL_CACHE_DIR"
        ),
        "profiles_dir_exists": os.path.isdir(profiles_dir),
        "project_dir_exists": os.path.isdir(project_dir),
    }
    cache_probe: dict = {}
    sf_dir = os.environ.get("SF_TEMPORARY_CREDENTIAL_CACHE_DIR")
    if sf_dir:
        cache_probe["sf_temp_stat"] = _path_stat_summary(sf_dir)
    xdg = os.environ.get("XDG_CACHE_HOME")
    if xdg:
        cache_probe["xdg_cache_home_stat"] = _path_stat_summary(xdg)
    if home := os.environ.get("HOME"):
        snowflake_cache = os.path.join(home, ".cache", "snowflake")
        cache_candidates["home_snowflake_cache_exists"] = os.path.isdir(snowflake_cache)
        try:
            os.makedirs(snowflake_cache, mode=0o700, exist_ok=True)
            cache_probe["home_cache_mkdir"] = "ok"
            cache_probe["home_cache_writable"] = os.access(snowflake_cache, os.W_OK)
        except OSError as exc:
            cache_probe["home_cache_mkdir"] = f"error:{exc}"

    _agent_debug_log(
        "dbt_task env before invoke",
        {
            "cmd": cmd,
            "target": target,
            "profiles_dir": profiles_dir,
            "project_dir": project_dir,
            "python": sys.executable,
            "dbt_version": str(dbt_version),
            "getuser": getpass.getuser(),
            **cache_candidates,
            "cache_probe": cache_probe,
        },
        hypothesis_id="A",
        location="ea_dbt.py:dbt_task:pre_invoke",
    )

    if sf_dir and "missing_or_error" in cache_probe.get("sf_temp_stat", ""):
        _agent_debug_log(
            "SF_TEMPORARY_CREDENTIAL_CACHE_DIR set but unusable; gosnowflake may skip HOME fallback",
            {"SF_TEMPORARY_CREDENTIAL_CACHE_DIR": sf_dir, **cache_probe},
            hypothesis_id="G",
            location="ea_dbt.py:dbt_task:sf_temp_bad",
        )

    # #region agent log
    _agent_debug_log(
        "dbt execution path",
        {
            "execution": "dbtRunner_in_process",
            "note": "dbt_bin_path in DAG config is not used by RunDbtDag",
        },
        hypothesis_id="C",
        location="ea_dbt.py:dbt_task:execution_mode",
    )
    # #endregion

    runner = dbtRunner()
    result: dbtRunnerResult = runner.invoke(
        cmd,
        project_dir=project_dir,
        profiles_dir=profiles_dir,
        target=target,
        select=select,
        vars=vars or {},
    )

    result_summary = {
        "success": result.success,
        "exception_type": type(result.exception).__name__ if result.exception else None,
        "exception_repr": repr(result.exception)[:500] if result.exception else None,
        "result_type": type(result.result).__name__ if result.result is not None else None,
    }
    if result.result is not None and hasattr(result.result, "results"):
        try:
            result_summary["n_results"] = len(result.result.results)
        except TypeError:
            pass

    _agent_debug_log(
        "dbt_task invoke finished",
        result_summary,
        hypothesis_id="B",
        location="ea_dbt.py:dbt_task:post_invoke",
    )

    if not result.success:
        # dbtRunnerResult.exception is populated only for unhandled exceptions,
        # and is None otherwise.
        raise AirflowFailException() from result.exception
