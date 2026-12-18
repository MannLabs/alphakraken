# https://airflow.apache.org/docs/docker-stack/build.html
ARG AIRFLOW_VERSION=3.4.1
# must match the python version of the constraint file in requirements_airflow.txt
ARG PYTHON_VERSION=3.13

FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

# Prevents Python from writing pyc files.
ENV PYTHONDONTWRITEBYTECODE=1

# Keeps Python from buffering stdout and stderr to avoid situations where
# the application crashes without emitting any logs due to buffering.
ENV PYTHONUNBUFFERED=1

# add root directory to the PYTHONPATH to enable importing the 'shared' module
# cf. README.md:A note on importing
ENV AIRFLOW_HOME=/opt/airflow
ENV PYTHONPATH "${PYTHONPATH}:${AIRFLOW_HOME}"
# Airflow puts this folder on the PYTHONPATH, default would be ${AIRFLOW_HOME}/plugins
ENV AIRFLOW__CORE__PLUGINS_FOLDER=${AIRFLOW_HOME}/lib

# set to "true" to enable the `docker` job engine
ARG INSTALL_DOCKER_ENGINE=false

COPY src/pipeline/requirements_airflow.txt /
COPY src/pipeline/requirements_docker_job_engine.txt /
COPY src/shared/requirements_shared.txt /
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" \
    -r /requirements_airflow.txt  \
    -r /requirements_shared.txt \
    && if [ "${INSTALL_DOCKER_ENGINE}" = "true" ]; then \
        pip install --no-cache-dir -r /requirements_docker_job_engine.txt; \
    fi


# Note that in docker-compose.yaml you can choose to import DAGs and lib via volume mounts,
# which makes code changes active immediately
COPY src/pipeline/dags /opt/airflow/dags
COPY src/pipeline/lib /opt/airflow/lib
# COPY src/pipeline/config /opt/airflow/config  # comment in once config folder is being used
COPY src/shared /opt/airflow/shared
