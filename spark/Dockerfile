FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyspark==3.5.5
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
WORKDIR /app
COPY analytics.py /app/analytics.py
ENTRYPOINT ["spark-submit", "--master", "local[2]", "--driver-memory", "1g", "/app/analytics.py"]
