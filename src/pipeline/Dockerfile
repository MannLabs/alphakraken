# https://airflow.apache.org/docs/docker-stack/build.html
ARG AIRFLOW_VERSION=3.4.1
# must match the python version of the constraint file in requirements_pipeline.txt
ARG PYTHON_VERSION=3.13

FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

# Prevents Python from writing pyc files.
ENV PYTHONDONTWRITEBYTECODE=1

# Keeps Python from buffering stdout and stderr to avoid situations where
# the application crashes without emitting any logs due to buffering.
ENV PYTHONUNBUFFERED=1

# add the src directory to the PYTHONPATH to enable importing the 'pipeline' and 'shared' packages
# cf. docs/development.md: A note on importing
ENV AIRFLOW_HOME=/opt/airflow
ENV PYTHONPATH "${PYTHONPATH}:${AIRFLOW_HOME}/src"
ENV AIRFLOW__CORE__DAGS_FOLDER=${AIRFLOW_HOME}/src/pipeline/dags

# set to "true" to enable the `docker` job engine
ARG INSTALL_DOCKER_ENGINE=false

COPY src/pipeline/requirements_pipeline.txt /
COPY src/pipeline/requirements_docker_job_engine.txt /
COPY src/shared/requirements_shared.txt /
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" \
    -r /requirements_pipeline.txt  \
    -r /requirements_shared.txt \
    && if [ "${INSTALL_DOCKER_ENGINE}" = "true" ]; then \
        pip install --no-cache-dir -r /requirements_docker_job_engine.txt; \
    fi


# Note that in docker-compose.yaml you can choose to import the code via volume mounts,
# which makes code changes active immediately
COPY src/pipeline/__init__.py /opt/airflow/src/pipeline/__init__.py
COPY src/pipeline/dags /opt/airflow/src/pipeline/dags
COPY src/pipeline/lib /opt/airflow/src/pipeline/lib
COPY src/pipeline/plugins /opt/airflow/src/pipeline/plugins
# COPY src/pipeline/config /opt/airflow/config  # comment in once config folder is being used
COPY src/shared /opt/airflow/src/shared
