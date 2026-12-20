# Bookworm still ships Java 17 (newer Debian releases dropped it)
FROM python:3.11-slim-bookworm

# Spark needs a Java runtime
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
CMD ["python", "-m", "streaming.stream_rx", "--source", "kafka", "--kafka", "kafka:9092", "--once"]
