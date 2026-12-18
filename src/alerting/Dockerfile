FROM python:3.13-slim-bookworm

WORKDIR /app

COPY shared/requirements_shared.txt requirements_shared.txt
COPY alerting/requirements_monitoring.txt requirements_monitoring.txt


RUN  --mount=type=cache,target=/root/.cache/pip \
     pip install -r requirements_shared.txt \
     && pip install -r requirements_monitoring.txt


COPY alerting/ .
COPY shared ./shared

CMD ["python", "main.py"]
