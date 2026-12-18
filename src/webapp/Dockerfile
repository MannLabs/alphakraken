# https://docs.streamlit.io/deploy/tutorials/docker
# same python version as src/pipeline/Dockerfile to allow shared requirements
FROM python:3.13-slim-bookworm

WORKDIR /app

RUN apt-get update && apt-get install -y \
    build-essential \
    curl \
    software-properties-common \
    git \
    && rm -rf /var/lib/apt/lists/*

COPY src/shared/requirements_shared.txt requirements_shared.txt
COPY src/webapp/requirements_webapp.txt requirements_webapp.txt

RUN  --mount=type=cache,target=/root/.cache/pip \
     pip install -r requirements_shared.txt \
     && pip install -r requirements_webapp.txt

COPY src/webapp webapp
COPY src/shared webapp/shared
COPY src/webapp/.streamlit .streamlit

# cf. README.md:A note on importing
ENV PYTHONPATH "${PYTHONPATH}:/app/webapp/"

EXPOSE 8501

HEALTHCHECK CMD curl --fail http://localhost:8501/_stcore/health

ENTRYPOINT ["streamlit", "run", "webapp/webapp.py", "--server.port=8501", "--server.address=0.0.0.0"]
