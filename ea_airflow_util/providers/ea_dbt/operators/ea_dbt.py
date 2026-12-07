import os

from airflow.sdk import task
from airflow.sdk.exceptions import AirflowFailException


def _normalize_snowflake_cache_env() -> None:
    """
    gosnowflake reads SF_TEMPORARY_CREDENTIAL_CACHE_DIR literally (no shell expansion).
    When it is set but invalid, the driver does not fall back to $HOME/.cache/snowflake.
    """
    raw = os.environ.get("SF_TEMPORARY_CREDENTIAL_CACHE_DIR")
    if not raw:
        return

    expanded = os.path.expandvars(os.path.expanduser(raw))
    if expanded != raw:
        os.environ["SF_TEMPORARY_CREDENTIAL_CACHE_DIR"] = expanded

    try:
        os.makedirs(expanded, mode=0o700, exist_ok=True)
    except OSError:
        os.environ.pop("SF_TEMPORARY_CREDENTIAL_CACHE_DIR", None)
        return

    if not os.path.isdir(expanded):
        os.environ.pop("SF_TEMPORARY_CREDENTIAL_CACHE_DIR", None)


@task
def dbt_task(
    cmd: str | list[str],
    project_dir: str,
    profiles_dir: str,
    target: str,
    select: str | list[str] = "*",
    vars: dict | None = None,
) -> None:
    from dbt.cli.main import dbtRunner, dbtRunnerResult

    if isinstance(cmd, str):
        cmd = [cmd]

    _normalize_snowflake_cache_env()

    runner = dbtRunner()
    result: dbtRunnerResult = runner.invoke(
        cmd,
        project_dir=project_dir,
        profiles_dir=profiles_dir,
        target=target,
        select=select,
        vars=vars or {},
    )

    if not result.success:
        # dbtRunnerResult.exception is populated only for unhandled exceptions,
        # and is None otherwise.
        raise AirflowFailException() from result.exception