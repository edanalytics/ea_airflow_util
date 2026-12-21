import os

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.standard.operators.python import PythonOperator

from ea_airflow_util.dags.ea_custom_dag import EACustomDAG
from ea_airflow_util.providers.ea_dbt.operators.ea_dbt import dbt_task


# You can pass the S3 `bucket` to this function, but if not, it will use the bucket defined in the Schema from
# the S3 Airflow connection.
# (see https://stackoverflow.com/questions/72091014/how-do-i-specify-a-bucket-name-using-an-s3-connection-in-airflow)
def upload_to_s3(conn_id: str, filename: str, key: str) -> None:  # , bucket_name: str
    content_type = "application/json"
    if ".html" in filename:
        content_type = "text/html"
    if ".css" in filename:
        content_type = "text/css"
    if ".svg" in filename:
        content_type = "image/svg+xml"
    hook = S3Hook(conn_id, extra_args={"ContentType": content_type})
    s3_bucket = hook.get_connection(conn_id).schema
    hook.load_file(filename=filename, key=key, replace=True, bucket_name=s3_bucket)


class UpdateDbtDocsDag:
    """
    :param environment:
    :param dbt_repo_path:
    :param dbt_target_name:
    :param dbt_bin_path:

    """

    def __init__(
        self,
        # environment: str,
        # required dbt paths and target
        dbt_repo_path: str,
        dbt_target_name: str,
        dbt_bin_path: str,
        dbt_docs_s3_conn_id: str,
        profiles_dir: str = "/home/airflow/.dbt",
        dbt_docs_custom_html: str | None = None,
        dbt_docs_custom_css: str | None = None,
        dbt_docs_images: list | None = None,
        **kwargs,
    ):
        # self.environment = environment
        self.dbt_docs_s3_conn_id = dbt_docs_s3_conn_id

        # dbt paths
        self.dbt_repo_path = dbt_repo_path
        self.dbt_target_name = dbt_target_name
        self.dbt_bin_path = dbt_bin_path
        self.profiles_dir = profiles_dir
        self.dbt_docs_custom_html = dbt_docs_custom_html
        self.dbt_docs_custom_css = dbt_docs_custom_css
        self.dbt_docs_images = dbt_docs_images

        self.dag = EACustomDAG(**kwargs)

    def update_dbt_docs(self, on_success_callback=None):

        dbt_compile_with_catalog = dbt_task.override(
            task_id="dbt_compile_with_catalog", dag=self.dag
        )(
            "compile",
            project_dir=self.dbt_repo_path,
            target=self.dbt_target_name,
            profiles_dir=self.profiles_dir,
            write_catalog=True,
        )

        dbt_docs_generate_task = dbt_task.override(
            task_id="dbt_generate_docs",
            dag=self.dag,
            on_success_callback=on_success_callback,
        )(
            ["docs", "generate"],
            project_dir=self.dbt_repo_path,
            target=self.dbt_target_name,
            profiles_dir=self.profiles_dir,
        )

        docs_files = [
            "target/index.html",
            "target/catalog.json",
            "target/manifest.json",
        ]
        # if a custom html file exists, replace the file path with configured path. do the same for css if exists
        if self.dbt_docs_custom_html:
            docs_files.remove("target/index.html")
            docs_files.append(self.dbt_docs_custom_html)
        if self.dbt_docs_custom_css:
            docs_files.append(self.dbt_docs_custom_css)
        if self.dbt_docs_images:
            for img in self.dbt_docs_images:
                docs_files.append(img)

        upload_tasks = []
        for docs_file in docs_files:
            # e.g. docs_file = 'target/index.html" -> s3_key = "index.html" -> task_id = "index"
            s3_key = docs_file.split("/")[-1]
            task_id = s3_key.split(".")[0]

            upload_tasks.append(
                PythonOperator(
                    task_id="upload_to_s3_" + task_id,
                    python_callable=upload_to_s3,
                    op_kwargs={
                        "conn_id": self.dbt_docs_s3_conn_id,
                        "filename": os.path.join(self.dbt_repo_path, docs_file),
                        "key": s3_key,
                    },
                    dag=self.dag,
                )
            )

        dbt_compile_with_catalog >> dbt_docs_generate_task >> upload_tasks
