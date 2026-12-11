FROM python:3.14-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

# Install Java 21 JDK (includes the Java compiler).
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-21-jre-headless && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

WORKDIR /app

# Install Python dependencies.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy Spark application.
COPY spark/ ./spark/

# Pre-download Hadoop Azure connector and dependencies.
RUN python -c "from pyspark.sql import SparkSession; s = SparkSession.builder.master('local[1]').appName('DependencyPreload').config('spark.jars.packages','org.apache.hadoop:hadoop-azure:3.5.0').getOrCreate(); s.stop()"

ENTRYPOINT ["python", "-m", "spark.pipelines.azure_road_safety_spark_pipeline"]