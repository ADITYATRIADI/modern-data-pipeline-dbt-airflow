FROM apache/airflow:3.1.5-python3.12
COPY requirements.txt requirements-duckdb.txt /tmp/
RUN mkdir -p /opt/airflow/state
RUN python -m venv /home/airflow/dbt-env && /home/airflow/dbt-env/bin/python -m pip install --no-cache-dir -r /tmp/requirements-duckdb.txt
ENV DBT_IN_DOCKER=1 DBT_PROJECT_DIR=/opt/airflow/dbt DBT_PROFILES_DIR=/opt/airflow/dbt/docker
COPY --chown=airflow:root . /opt/airflow/dbt/
COPY --chown=airflow:root dags/dbt_project_dag.py dags/reporting_dag.py /opt/airflow/dags/
RUN ln -s /home/airflow/dbt-env/bin/dbt /home/airflow/.local/bin/dbt
