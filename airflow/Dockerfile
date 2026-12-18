FROM apache/airflow@sha256:3279dee69259e0f1f0009c42a46fde793572d36dd1fa78632cdc0654a0dcdabb

USER airflow

COPY constraints-3.4.1-py312-override.txt /tmp/constraints-3.4.1-py312-override.txt

RUN pip install --no-cache-dir \
        "apache-airflow==3.4.1" \
        "apache-airflow-providers-standard==1.22.1" \
        "apache-airflow-providers-cncf-kubernetes==12.0.0" \
        "apache-airflow-providers-common-sql==3.2.0" \
        "urllib3==2.8.1" \
        --constraint /tmp/constraints-3.4.1-py312-override.txt \
    && pip check

COPY requirements-dbt.lock /tmp/requirements-dbt.lock

RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.lock \
    && /home/airflow/dbt-venv/bin/pip check
