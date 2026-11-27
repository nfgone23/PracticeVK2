FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir pyspark==3.5.3 psycopg2-binary==2.9.9

WORKDIR /app
COPY stream_job.py .

ENV TZ=UTC \
    PYSPARK_PYTHON=python

CMD ["python", "stream_job.py"]
