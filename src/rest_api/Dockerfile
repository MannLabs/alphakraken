FROM python:3.13-slim-bookworm
# Set environment variables
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

# for the healthcheck in docker-compose.yaml
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

# Create a non-root user
RUN useradd -m appuser

# Set the working directory
WORKDIR /app

# Install Python dependencies
COPY src/rest_api/requirements_rest_api.txt .
COPY src/shared/requirements_shared.txt .
RUN pip install --upgrade pip && pip install -r requirements_rest_api.txt && pip install -r requirements_shared.txt

COPY --chown=appuser:appuser src/rest_api src/rest_api
COPY --chown=appuser:appuser src/shared src/shared

ENV PYTHONPATH=/app/src

USER appuser

ENV REST_API_PORT=8090
EXPOSE $REST_API_PORT

CMD ["python", "-m", "rest_api.main"]
