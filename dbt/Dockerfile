# dbt job image for Azure Container Apps.
# Build in the cloud from this folder:  az acr build --registry crscipbjj --image dbt:v1 .
# The job runs `dbt build --target cloud`: schema mart, signed in with the job's managed
# identity (set AZURE_CLIENT_ID on the job to the client ID of id-scip-jobs).
FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DBT_PROFILES_DIR=/app \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false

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

RUN useradd --create-home --uid 10001 app
WORKDIR /app
RUN chown app:app /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# dbt writes target/ and logs/ next to the project, so the app user owns it.
COPY --chown=app:app . .
USER app

ENTRYPOINT ["dbt"]
CMD ["build", "--target", "cloud"]
