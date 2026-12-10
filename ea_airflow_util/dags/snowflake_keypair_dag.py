from airflow.decorators import task
from airflow.exceptions import AirflowSkipException
from airflow.models.param import Param
from airflow.operators.python import get_current_context

from ea_airflow_util.dags.ea_custom_dag import EACustomDAG
from ea_airflow_util.callables import snowflake_keypair


@task
def get_keypairs_to_rotate() -> list[str]:
    snowflake_users = get_current_context()["params"]["snowflake_users"]
    if not snowflake_users:
        raise AirflowSkipException("No users specified to rotate!")
    return snowflake_users


@task(map_index_template="{{ task.parameters['snowflake_user'] }}")
def rotate_keypairs(
    key_rotator_conn_id: str,
    snowflake_user: str,
    output_dir: str,
) -> dict[str, str]:
    return snowflake_keypair.rotate_keypair(
        key_rotator_conn_id=key_rotator_conn_id,
        snowflake_user=snowflake_user,
        output_dir=output_dir,
    )


class SnowflakeKeypairRotationDag:
    def __init__(
        self,
        *,
        key_rotator_conn_id: str,
        snowflake_users: list[str],
        key_dir: str = "/efs/snowflake_keys",
        **kwargs
    ) -> None:
        self.key_rotator_conn_id = key_rotator_conn_id
        self.snowflake_users = snowflake_users
        self.key_dir = key_dir

        params = {
            "snowflake_users": Param(
                default=[],
                examples=self.snowflake_users,
                type="array",
                description="Subset which users to rotate.",
            ),
        }

        self.dag = EACustomDAG(params=params, **kwargs)
        self.build_snowflake_keypair_rotation_dag()

    def build_snowflake_keypair_rotation_dag(self) -> None:
        with self.dag:
            users_to_rotate = get_keypairs_to_rotate()
            rotate_keypairs.partial(
                key_rotator_conn_id=self.key_rotator_conn_id,
                output_dir=self.key_dir,
            ).expand(snowflake_user=users_to_rotate)
