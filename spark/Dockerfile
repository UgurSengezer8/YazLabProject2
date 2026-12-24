FROM apache/spark:3.5.3-python3

USER root
# Kafka baglayicisi icin ivy onbellegi (Compose'da volume olarak tutulur)
RUN mkdir -p /opt/ivy /tmp/checkpoints && chown -R spark:spark /opt/ivy /tmp/checkpoints
COPY kpi_job.py /app/kpi_job.py
USER spark

ENV SPARK_KAFKA_PACKAGE=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3

CMD ["sh", "-c", "/opt/spark/bin/spark-submit --master local[2] --conf spark.jars.ivy=/opt/ivy --packages $SPARK_KAFKA_PACKAGE /app/kpi_job.py"]
