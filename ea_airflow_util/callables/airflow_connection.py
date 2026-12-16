import logging

from airflow_client.client import (
    ApiClient,
    Configuration,
    ConnectionApi,
    ConnectionBody,
    DAGApi
)

logger = logging.getLogger(__name__)


def get_airflow_client_config():
    """
    Create an `airflow_client.client.Configuration` object, which is required
    for constructing an `airflow_client.client.ApiClient`

    This function assumes the following defaults:
    - There is a connection in Airflow called `airflow-admin-api`
    - That connection contains the username and password for an Admin user in the same Airflow.
    - You will be making requests to your own Airflow (hostname is http://localhost:8080)
    - You don't need to configure the `ApiClient` in other ways.

    If you need custom behavior, you are welcome to create your own `Configuration` object.

    See Airflow's "Getting Started" for more information:
    https://github.com/apache/airflow-client-python#getting-started
    """

    import requests
    from airflow.models.connection import Connection
    from airflow.sdk.exceptions import AirflowFailException, AirflowNotFoundException

    try:
        conn = Connection.get_connection_from_secrets("airflow-admin-api")
    except AirflowNotFoundException as e:
        raise AirflowFailException(
            "When trying to create an Airflow Client Configuration object, "
            "I tried fetching the admin username and password from an Airflow "
            "connection called `airflow-admin-api`, but Connection.get_connection_from_secrets() "
            "did not turn it up. If it exists, then please submit a ticket. Otherwise, "
            "please follow the instructions in this document to set up the user and "
            "connection to use the Airflow Client: "
            "https://edanalytics.slite.com/app/docs/uTcc8vOMI55OpX"
        ) from e

    if not conn.login:
        raise AirflowFailException(
            "The airflow-admin-api Connection is missing a username in the 'login' field. "
            "Please ensure that the 'login' field is set to the username of the Airflow Admin API user. "
            "For more information about setting up the Admin user, see this guide: "
            "https://edanalytics.slite.com/app/docs/uTcc8vOMI55OpX"
        )

    if not conn.password:
        raise AirflowFailException(
            "The airflow-admin-api Connection is missing a password in the 'password' field. "
            "Please ensure that the 'password' field is set to the password of the Airflow Admin API user."
            "For more information about setting up the Admin user, see this guide: "
            "https://edanalytics.slite.com/app/docs/uTcc8vOMI55OpX"
        )

    logger.info("Attempting to fetch Airflow Python API access token")
    response = requests.post(
        "http://localhost:8080",
        json={
            "username": conn.login,
            "password": conn.password,
        },
        headers={"Content-Type": "application/json"},
    )

    if response.status_code != 201:
        raise RuntimeError(
            f"Failed to get access token: {response.status_code} {response.text}"
        )

    access_token = response.json()["access_token"]

    configuration = Configuration(
        host="http://localhost:8080", access_token=access_token
    )
    return configuration


def create_conn(
    conn_id,
    login,
    password,
    conn_type="http",
    host=None,
    config: Configuration | None = None,
):
    with ApiClient(config or get_airflow_client_config()) as client:
        conn_body = ConnectionBody(
            connection_id=conn_id,
            conn_type=conn_type,
            host=host,
            login=login,
            password=password,
        )
        api = ConnectionApi(client)
        # TODO: Test that this raises an exception on failure.
        api.post_connection(conn_body)


# TODO: Might error if the conn doesn't exist?
def upsert_conn(
    conn_id, conn_type, login, password, host=None, config: Configuration | None = None
):
    with ApiClient(config or get_airflow_client_config()) as client:
        conn_body = ConnectionBody(
            connection_id=conn_id,
            conn_type=conn_type,
            host=host,
            login=login,
            password=password,
        )
        api = ConnectionApi(client)
        api.patch_connection(
            conn_id, conn_body, update_mask=["conn_type", "host", "login", "password"]
        )


def list_conn(
    pattern: str | None = None, config: Configuration | None = None
) -> list[str]:
    conn_ids = []
    with ApiClient(config or get_airflow_client_config()) as client:
        response = ConnectionApi(client).get_connections(connection_id_pattern=pattern)
        conn_ids = [conn.connection_id for conn in response.connections]

    return conn_ids


def list_dags(
    config: Configuration | None = None,
    **kwargs  # Keyword arguments to pass to DagApi.list_dags()
) -> list[str]:
    """
    List DAGs using the DAGApi.get_dags() endpoint.
    https://github.com/apache/airflow-client-python/blob/main/docs/DAGApi.md#parameters-6
    """
    dag_ids = []

    with ApiClient(config or get_airflow_client_config()) as client:
        dag_api = DAGApi(client)

        offset = 0
        limit = 100
        while True:
            dag_collection = dag_api.get_dags(limit=limit, offset=offset, **kwargs)
            dag_ids.extend(dag_info.dag_id for dag_info in dag_collection.dags)

            # The total number of entries is always saved in the response object.   
            if len(dag_ids) >= dag_collection.total_entries:
                break
            if not dag_collection.dags:
                raise RuntimeError(
                    "Airflow API returned an empty DAG page before all DAGs were retrieved."
                )
            offset += len(dag_collection.dags)

    return dag_ids
