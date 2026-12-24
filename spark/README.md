# spark-kpi

`traffic.raw`'u okur, `sim_time` üzerinden kayan pencerelerle (varsayılan 30 sn pencere, 10 sn kayma)
kavşak KPI'larını hesaplar ve `traffic.kpi`'ye yazar. Karar vermez.

## Çalıştırma

Spark artık Compose servisi olarak (`spark-kpi`) diğerleriyle birlikte başlar:

```powershell
docker compose up -d --build
docker logs -f spark-kpi
```

Köprü hazır değilken test için ayrı bir terminalde sahte üreticiyi çalıştır:

```powershell
pip install -r producer/requirements.txt
python producer/fake_producer.py
```

KPI'lar `traffic.kpi` topic'ine yazılır. ClickHouse bu topic'i Kafka engine tablosuyla
okuyup `kpi` tablosuna kaydeder (bkz. `infra/clickhouse/init/01_schema.sh`).

## Ayarlar (ortam değişkenleri)

| Değişken | Varsayılan |
|---|---|
| KAFKA_BOOTSTRAP | kafka:29092 |
| KAFKA_TOPIC_RAW / KAFKA_TOPIC_KPI | traffic.raw / traffic.kpi |
| KPI_WINDOW / KPI_SLIDE / KPI_WATERMARK | 30 seconds / 10 seconds / 5 seconds |
| CHECKPOINT_DIR | /tmp/checkpoints/spark-kpi |
| KPI_CONSOLE | 1 (KPI'ları konsola da basar; .env içinde 0) |

Not: Watermark `sim_time`'a göre çalışır. Yeni bir koşu `sim_time=0`'dan başladığında mesajları
"geç" sayılıp atılabilir. Deney koşuları arasında Spark job'ını yeniden başlat (checkpoint'i temizleyerek).
