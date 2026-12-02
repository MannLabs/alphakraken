FROM python:3.11-slim-bookworm
# Set environment variables
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

# for the healthcheck in docker-compose.yaml
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

# Set the working directory
WORKDIR /app

# Install Python dependencies
COPY mcp_server/requirements_mcp.txt .
COPY shared/requirements_shared.txt .
RUN pip install --upgrade pip && pip install -r requirements_mcp.txt && pip install -r requirements_shared.txt

COPY mcp_server mcp_server
COPY shared shared

# the yaml holds the display paths, cf. shared.display_paths
RUN mkdir -p /opt/airflow/envs
COPY envs/alphakraken.*.yaml /opt/airflow/envs
# avoid sensitive data in the container
RUN sed -i '/\(username\|password\)/d'  /opt/airflow/envs/alphakraken.*.yaml

# only required for streamable-http
ENV MCP_PORT=8089
EXPOSE $MCP_PORT

CMD ["python", "-m", "mcp_server.server"]

# Create a non-root user
RUN useradd -m appuser
USER appuser

# build with
# docker build -t mcpserver -f mcp_server/Dockerfile .
# run
# docker run -t mcpserver

# TODO logs
