# Airflow with the CDEBite pipeline package and DAGs, plus dbt in its own environment.
FROM apache/airflow:3.4.1-python3.12

# dbt needs python-dateutil<3, which conflicts with Airflow's environment.
USER root
RUN python -m venv /opt/dbt-venv && chown -R airflow:0 /opt/dbt-venv
USER airflow
COPY --chown=airflow:0 dbt/requirements.txt dbt/constraints.txt /opt/dbt-venv/
RUN /opt/dbt-venv/bin/pip install --no-cache-dir \
    -r /opt/dbt-venv/requirements.txt -c /opt/dbt-venv/constraints.txt

# Naming the image's Airflow version stops pip from upgrading or replacing it.
COPY --chown=airflow:0 pyproject.toml /opt/cdebite/
COPY --chown=airflow:0 src /opt/cdebite/src
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" /opt/cdebite

COPY --chown=airflow:0 certs /opt/airflow/certs
COPY --chown=airflow:0 dbt /opt/airflow/dbt
COPY --chown=airflow:0 dags /opt/airflow/dags

# dbt writes build output and logs here instead of inside the project.
ENV DBT_PROJECT_DIR=/opt/airflow/dbt \
    DBT_PROFILES_DIR=/opt/airflow/dbt \
    DBT_TARGET_PATH=/tmp/dbt/target \
    DBT_LOG_PATH=/tmp/dbt/logs
