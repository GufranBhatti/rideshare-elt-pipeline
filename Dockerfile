# 1. Start with the official Airflow image
FROM apache/airflow:2.9.0

# 2. Switch to 'root' (Administrator) to install system software
USER root

# 3. Install Java 17 (Required for PySpark)
RUN apt-get update && \
    apt-get install -y openjdk-17-jre-headless && \
    apt-get clean

# 4. Set the JAVA_HOME variable for the Linux container
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# 5. Switch back to the safe 'airflow' user
USER airflow

# 6. Install our specific Python dependencies
RUN pip install --no-cache-dir \
    pyspark \
    pyarrow \
    google-cloud-storage \
    requests \
    dbt-bigquery \
    click==8.2.1 \
    redis==4.6.0