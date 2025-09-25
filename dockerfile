# Start from official Airflow image (pick your version)
FROM apache/airflow:2.10.2 

# Switch to root to install extra packages
USER root

# Install system-level dependencies (e.g. postgres client)
RUN apt-get update && apt-get install -y --no-install-recommends \
    postgresql-client \
    && rm -rf /var/lib/apt/lists/*

# Switch back to airflow user
USER airflow

# Copy requirements and install Python dependencies
COPY requirements.txt /
RUN pip install --no-cache-dir -r /requirements.txt

# Copy your project files into the Airflow home
COPY --chown=airflow:airflow scripts/ /opt/airflow/scripts/
COPY --chown=airflow:airflow data/ /opt/airflow/data/
COPY --chown=airflow:airflow sql/ /opt/airflow/sql/
