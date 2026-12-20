FROM python:3.13-slim-bookworm
# Set environment variables
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

# for the healthcheck in docker-compose.yaml
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

# Set the working directory
WORKDIR /app

# Install Python dependencies
COPY src/mcp_server/requirements_mcp_server.txt .
COPY src/shared/requirements_shared.txt .
RUN pip install --upgrade pip && pip install -r requirements_mcp_server.txt && pip install -r requirements_shared.txt

COPY src/mcp_server src/mcp_server
COPY src/shared src/shared

ENV PYTHONPATH=/app/src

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
