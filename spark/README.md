# spark-kpi

`traffic.raw`'u okur, `sim_time` üzerinden kayan pencerelerle (varsayılan 30 sn pencere, 10 sn kayma)
kavşak KPI'larını hesaplar ve `traffic.kpi`'ye yazar. Karar vermez.

## Çalıştırma (Compose servisi eklenmeden önce)

```powershell
docker compose up -d                     # Kafka, ClickHouse, Grafana
docker network ls                        # yazlabproject2_default gibi bir ad

docker run --rm -it --network yazlabproject2_default `
  -v "${PWD}/spark:/app" -e KAFKA_BOOTSTRAP=kafka:29092 `
  apache/spark:3.5.3-python3 `
  /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /app/kpi_job.py
```

Ayrı bir terminalde sahte üreticiyi çalıştır:

```powershell
pip install -r producer/requirements.txt
python producer/fake_producer.py
```

## Ayarlar (ortam değişkenleri)

| Değişken | Varsayılan |
|---|---|
| KAFKA_BOOTSTRAP | kafka:29092 |
| KAFKA_TOPIC_RAW / KAFKA_TOPIC_KPI | traffic.raw / traffic.kpi |
| KPI_WINDOW / KPI_SLIDE / KPI_WATERMARK | 30 seconds / 10 seconds / 5 seconds |
| CHECKPOINT_DIR | /tmp/checkpoints/spark-kpi |
| KPI_CONSOLE | 1 (KPI'ları konsola da basar) |

Not: Watermark `sim_time`'a göre çalışır. Yeni bir koşu `sim_time=0`'dan başladığında mesajları
"geç" sayılıp atılabilir. Deney koşuları arasında Spark job'ını yeniden başlat (checkpoint'i temizleyerek).
