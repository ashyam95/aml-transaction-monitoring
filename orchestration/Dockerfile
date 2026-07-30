# Airflow image extended with what our tasks need: a JVM for Spark, the
# pipeline's Python dependencies, and the Delta jars baked in so task runs
# never reach out to the network (immutable-image principle).
#
# Corporate-proxy support: drop a CA bundle as orchestration/certs/*.crt
# (gitignored) and it is installed into the system trust store before any
# network fetch; proxy env vars pass through as standard build args.
FROM apache/airflow:3.3.0-python3.11

USER root
COPY orchestration/certs/ /usr/local/share/ca-certificates/extra/
RUN update-ca-certificates \
    && apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
# `update-ca-certificates` fixes apt and anything using the system store, but
# pip ships its own certifi bundle and ignores it — so behind a TLS-inspecting
# proxy every pip install fails with CERTIFICATE_VERIFY_FAILED while apt works
# fine. Pointing pip at the system store is what makes the certs/ mechanism
# above actually cover Python packaging. Harmless without a proxy: it is the
# same trust store pip would otherwise approximate.
ENV PIP_CERT=/etc/ssl/certs/ca-certificates.crt

USER airflow
# Only the pipeline's runtime deps — not the dev set. Installing the full
# requirements.txt here would put pytest, ruff, and the data generator in a
# runtime image, and would fight Airflow's own pins (3.3.0 constrains
# numpy==1.26.4, pandas==2.1.4). Resolving against Airflow's constraints makes
# any future overlap fail at build time instead of at DAG-run time; `pip check`
# then proves the resulting environment is internally consistent.
ARG AIRFLOW_VERSION=3.3.0
ARG PYTHON_VERSION=3.11
COPY requirements-pipeline.txt /tmp/requirements-pipeline.txt
RUN pip install --no-cache-dir -r /tmp/requirements-pipeline.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    && pip check

# dbt gets its own virtualenv, and it is not optional. dbt-core cannot be
# installed beside Airflow 3.3: Airflow's constraints pin isodate==0.7.2 and
# pathspec==1.1.1, while dbt-common requires isodate<0.7 and pathspec<1.1.
# There is no version of dbt that resolves against that set, so installing it
# into this environment fails the build with ResolutionImpossible.
#
# A separate interpreter is the standard answer — it is why Airflow ships
# ExternalPythonOperator at all. The venv is isolated from the Airflow
# environment on purpose: the two dependency trees must never meet.
#
# Built as root and left read-only to the airflow user, which only needs to
# execute it. Deliberately NOT resolved against Airflow's constraint file.
USER root
ENV AML_DBT_PYTHON=/opt/dbt-venv/bin/python
COPY requirements-dbt.txt /tmp/requirements-dbt.txt
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt \
    && /opt/dbt-venv/bin/pip check \
    && /opt/dbt-venv/bin/python -c "import dbt.version; print('dbt', dbt.version.__version__)"
USER airflow

# Bake the Delta jars into pyspark's jar dir: build_spark() detects them and
# skips the Ivy fetch entirely, so Spark sessions start offline and fast.
ARG DELTA_VERSION=3.3.2
ARG ANTLR_VERSION=4.9.3
RUN JARS=$(python -c "import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), 'jars'))") \
    && curl -fsSL -o "$JARS/delta-spark_2.12-${DELTA_VERSION}.jar" \
        "https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar" \
    && curl -fsSL -o "$JARS/delta-storage-${DELTA_VERSION}.jar" \
        "https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar" \
    && curl -fsSL -o "$JARS/antlr4-runtime-${ANTLR_VERSION}.jar" \
        "https://repo1.maven.org/maven2/org/antlr/antlr4-runtime/${ANTLR_VERSION}/antlr4-runtime-${ANTLR_VERSION}.jar"
