FROM python:3.13-slim-bookworm

WORKDIR /app

COPY src/shared/requirements_shared.txt requirements_shared.txt
COPY src/alerting/requirements_monitoring.txt requirements_monitoring.txt


RUN  --mount=type=cache,target=/root/.cache/pip \
     pip install -r requirements_shared.txt \
     && pip install -r requirements_monitoring.txt


COPY src/alerting src/alerting
COPY src/shared src/shared

ENV PYTHONPATH=/app/src

CMD ["python", "-m", "alerting.main"]
