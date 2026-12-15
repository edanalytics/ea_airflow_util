import textwrap

from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
from airflow.sdk import Variable


def get_base_url(context: dict) -> str:
    """
    Get this Stadium's base url. Looks like
    "https://district-dev.getstadium.org" (no trailing slash).

    Airflow v3 changed its behavior of its environment variable
    `AIRFLOW__API__BASE_URL` (we were using the v2 equivalent
    `AIRFLOW__WEBSERVER__BASE_URL`), such that setting it prevented task
    execution. So now we set the same value to a custom variable,
    `AIRFLOW_VAR_STADIUM_BASE_URL`.

    If `AIRFLOW_VAR_STADIUM_BASE_URL` is not set for some reason, this function
    will fallback to `context["ti"].log_url`, which is constructed using
    `AIRFLOW__API__BASE_URL`, which will be `http://localhost:8080`, unless
    ya'll have figured out what the deal is with `AIRFLOW__API__BASE_URL` and
    started using it again.
    """
    return Variable.get("stadium_base_url", context["ti"].log_url)


def _execute_slack_message(http_conn_id: str, message: str, **kwargs):
    """
    This class runs the SlackWebhookOperator with prebuilt messages.
    https://airflow.apache.org/docs/apache-airflow-providers-slack/stable/_api/airflow/providers/slack/operators/slack_webhook/index.html

    Kwargs in init are passed to SlackWebhookOperator.
    """
    return SlackWebhookHook(slack_webhook_conn_id=http_conn_id, **kwargs).send(
        text=message
    )


def slack_alert_failure(context: dict, http_conn_id: str, **kwargs):
    message = textwrap.dedent(f"""
        :red_circle: Task Failed. 
        *Task*: {context["ti"].task_id}
        *Dag*: {context["ti"].dag_id}
        *Execution Time*: {context["dag_run"].logical_date}
        *Log Url*: {get_base_url(context)}
    """)
    return _execute_slack_message(http_conn_id=http_conn_id, message=message, **kwargs)


def slack_alert_success(context: dict, http_conn_id: str, **kwargs):
    message = textwrap.dedent(f"""
        :heavy_check_mark: Task Succeeded. 
        *Task*: {context["ti"].task_id}
        *Dag*: {context["ti"].dag_id}
        *Execution Time*: {context["dag_run"].logical_date}
    """)
    return _execute_slack_message(http_conn_id=http_conn_id, message=message, **kwargs)


def slack_alert_sla_miss(http_conn_id: str, *args, slas: list, **kwargs):
    """
    Inspired by this StackOverflow: https://stackoverflow.com/questions/64040649
    Note: SLA callbacks require 5 arguments be provided. We only use `slas` to build the message.

    """
    dag_id = slas[0].dag_id
    task_id = slas[0].task_id
    execution_date = slas[0].execution_date.isoformat()

    message = textwrap.dedent(f"""
        :sos: *SLA has been missed.*
        *Task*: {task_id}
        *Dag*: {dag_id}
        *Execution Time*: {execution_date}
    """)
    return _execute_slack_message(http_conn_id=http_conn_id, message=message, **kwargs)


def slack_alert_download_failure(
    context: dict,
    http_conn_id: str,
    remote_path: str,
    local_path: str,
    error: str | Exception,
    **kwargs,
):
    message = textwrap.dedent(f"""
        :red_circle: File did not download
        *Remote Path*: {remote_path}
        *Local Path*: {local_path}
        *Task*: {context["ti"].task_id}
        *Dag*: {context["ti"].dag_id}
        *Execution Time*: {context["dag_run"].logical_date}
        *Log Url*: {get_base_url(context)}
        *Error*: {error}
    """)
    return _execute_slack_message(http_conn_id=http_conn_id, message=message, **kwargs)


def slack_alert_s3_upload_failure(
    context: dict,
    http_conn_id: str,
    local_path: str,
    file_key: str,
    error: str | Exception,
    **kwargs,
):
    message = textwrap.dedent(f"""
        :red_circle: File did not upload to S3
        *File Path*: {local_path}
        *File Key*: {file_key}
        *Task*: {context["ti"].task_id}
        *Dag*: {context["ti"].dag_id}
        *Execution Time*: {context["dag_run"].logical_date}
        *Log Url*: {get_base_url(context)}
        *Error*: {error}
    """)
    return _execute_slack_message(http_conn_id=http_conn_id, message=message, **kwargs)


def slack_alert_insert_failure(
    context: dict,
    http_conn_id: str,
    file_key: str,
    table: str,
    error: str | Exception,
    **kwargs,
):
    message = textwrap.dedent(f"""
        :red_circle: File did not insert to database
        *File Key*: {file_key}
        *Dest Table*: {table}
        *Task*: {context["ti"].task_id}
        *Dag*: {context["ti"].dag_id}
        *Execution Time*: {context["dag_run"].logical_date}
        *Log Url*: {get_base_url(context)}
        *Error*: {error}
    """)
    return _execute_slack_message(http_conn_id=http_conn_id, message=message, **kwargs)


def slack_alert_file_format_failure(
    context: dict,
    http_conn_id: str,
    local_path: str,
    file_type: str,
    cols_expected: list,
    cols_found: list,
    **kwargs,
):
    message = textwrap.dedent(f"""
        :red_circle: File did not match expected spec
        *File Path*: {local_path}
        *File Type*: {file_type}
        *Exp. Cols*: {cols_expected}
        *Found Cols*: {cols_found}
        *Task*: {context["ti"].task_id}
        *Dag*: {context["ti"].dag_id}
        *Execution Time*: {context["dag_run"].logical_date}
        *Log Url*: {get_base_url(context)}
    """)
    return _execute_slack_message(http_conn_id=http_conn_id, message=message, **kwargs)


def slack_alert_match_spec_failure(
    context: dict,
    http_conn_id: str,
    local_path: str,
    error: str | Exception,
    **kwargs,
):
    message = textwrap.dedent(f"""
        :red_circle: File did not match file spec
        *File Path*: {local_path}
        *Task*: {context["ti"].task_id}
        *Dag*: {context["ti"].dag_id}
        *Execution Time*: {context["dag_run"].logical_date}
        *Log Url*: {get_base_url(context)}
        *Error*: {error}
    """)
    return _execute_slack_message(http_conn_id=http_conn_id, message=message, **kwargs)
