import logging
import subprocess

from airflow.sdk import task
from airflow.sdk.exceptions import AirflowFailException

logger = logging.getLogger(__name__)


@task
def dbt_task(
    cmd: str | list[str],
    project_dir: str,
    profiles_dir: str,
    target: str,
    select: str | list[str] = "*",
    vars: dict | None = None,
    full_refresh: bool = False,
    write_catalog: bool = False,
    dbt_bin_path: str = "/home/airflow/.venv/airflow/bin/dbt",
) -> None:

    args = [cmd] if isinstance(cmd, str) else cmd
    args.insert(0, dbt_bin_path)

    args.extend(
        [
            "--project-dir",
            project_dir,
            "--profiles-dir",
            profiles_dir,
            "--target",
            target,
        ]
    )

    if isinstance(select, str):
        select = [select]

    for s in select:
        args.extend(["--select", s])

    if vars:
        args.extend(["--vars", vars])

    if full_refresh:
        args.append("--full-refresh")

    if write_catalog:
        args.append("--write-catalog")

    try:
        logger.info(f"Running dbt with args: {args}")
        subprocess.run(args, check=True, capture_output=False)
    except subprocess.CalledProcessError as e:
        raise AirflowFailException() from e
