# Ingestion job image for Azure Container Apps.
# Build in the cloud from this folder:  az acr build --registry crscipbjj --image ingest:v1 .
FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Microsoft ODBC Driver 18 for SQL Server (Debian 12 repository).
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && curl -fsSL -o /tmp/packages-microsoft-prod.deb https://packages.microsoft.com/config/debian/12/packages-microsoft-prod.deb \
    && dpkg -i /tmp/packages-microsoft-prod.deb \
    && rm /tmp/packages-microsoft-prod.deb \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 unixodbc \
    && apt-get purge -y --auto-remove curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ingest/ ingest/

RUN useradd --create-home --uid 10001 app
USER app

# No arguments: advance the replay clock by one step (STEP_DAYS).
ENTRYPOINT ["python", "-m", "ingest"]
