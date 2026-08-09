# apache/airflow:2.10.4-python3.11 + openjdk-17-headless (PySpark's JVM) + this project's deps via uv.
FROM apache/airflow:2.10.4-python3.11

USER root

# openjdk-17-headless: PySpark needs a real JVM. -headless because this
# container never renders anything -- no X11/GUI libs needed, smaller image.
# procps: PySpark's own launch scripts (load-spark-env.sh) shell out to
# `ps`; without it Spark still runs, but every task logs a spurious
# "ps: command not found" warning.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jdk-headless procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Debian's openjdk-17 package installs to /usr/lib/jvm/java-17-openjdk-<arch>,
# where <arch> is dpkg's arch name -- which is exactly Docker buildx's
# TARGETARCH (amd64 on GitHub's runners, arm64 on this project's author's
# M1 dev machine via Docker Desktop). Using the build arg instead of
# hardcoding one architecture is what makes this Dockerfile build correctly
# on both.
ARG TARGETARCH
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-${TARGETARCH}
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow

COPY --chown=airflow:root pyproject.toml uv.lock /opt/airflow/equiflow/
WORKDIR /opt/airflow/equiflow

# --no-emit-project: export equiflow's *dependencies* only, not equiflow
# itself as an editable install. The image never `pip install`s this
# project -- PYTHONPATH (set below) pointing at the copied src/ is what
# makes `import equiflow` work, so uv's own editable-install metadata step
# (which would otherwise need pyproject.toml's readme = "README.md" file
# present in the build context) is skipped entirely.
RUN pip install --no-cache-dir uv \
    && uv export --no-hashes --no-dev --no-emit-project --extra airflow -o /tmp/requirements.txt \
    && pip install --no-cache-dir -r /tmp/requirements.txt

COPY --chown=airflow:root src/ /opt/airflow/equiflow/src/
COPY --chown=airflow:root dags/ /opt/airflow/dags/
COPY --chown=airflow:root tests/fixtures/ /opt/airflow/equiflow/tests/fixtures/

ENV PYTHONPATH=/opt/airflow/equiflow/src:$PYTHONPATH
ENV EQUIFLOW_DATA_SOURCE=fixture

WORKDIR /opt/airflow
