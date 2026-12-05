FROM flink:1.20.3-scala_2.12-java17

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3.10-venv ca-certificates wget \
    && rm -rf /var/lib/apt/lists/* \
    && python3.10 -m venv /opt/pyflink \
    && /opt/pyflink/bin/pip install --no-cache-dir apache-flink==1.20.3

RUN wget -nv -O /opt/flink/lib/flink-sql-connector-kafka-3.4.0-1.20.jar \
    https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar

COPY windowing_job.py /opt/flink/usrlib/windowing_job.py
