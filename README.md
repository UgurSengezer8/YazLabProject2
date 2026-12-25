# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Berlin'de gerçek bir yol ağı üzerinde birbirini etkileyen 3 sinyalize kavşağı SUMO ile simüle eden,
trafik verisini Kafka üzerinden Spark Structured Streaming ile gerçek zamanlı analiz eden ve
eşik tabanlı bir karar servisiyle sinyal planlarını otomatik değiştiren prototip sistem.

## Mimari

```
 SUMO (Berlin ağı)                                                    Grafana (dashboard)
   │  TraCI                                                                  ▲
   ▼                                                                         │
 sumo-bridge ──traffic.raw──► Kafka ──► spark-kpi ──traffic.kpi──► Kafka ──► ClickHouse
   ▲                                    (30 sn pencere,                │
   │                                     10 sn kayma)                  ▼
   └──────────traffic.decision◄──── Kafka ◄──────────────────── decision-service
   (plan uygulanır, traffic.applied'a gecikme yazılır)          (eşik + hysteresis +
                                                                 ardışık pencere +
                                                                 min. kontrol aralığı)
```

| Servis             | Görev                                                                                                                                 |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------- |
| `sumo-bridge`      | SUMO'yu TraCI ile çalıştırır, her 5 sim saniyesinde kavşak ölçümlerini `traffic.raw`'a yazar, kararları uygular                       |
| `spark-kpi`        | `sim_time` üzerinden kayan pencerelerle kuyruk, bekleme, hız ve doluluk ortalamalarını hesaplar, `traffic.kpi`'ye yazar. Karar vermez |
| `decision-service` | KPI'lara eşik kurallarını uygular, gerekirse `traffic.decision`'a yeni plan yazar                                                     |
| `clickhouse`       | Tüm topic'leri zaman serisi olarak saklar                                                                                             |
| `grafana`          | Kavşak durumu, aktif plan, kuyruk/bekleme, plan değişiklik zaman çizelgesi ve uçtan uca gecikme                                       |

## Hızlı başlangıç (tek komut)

```
cp .env.example .env    # yoksa: bash scripts/env_ekle.sh
docker compose up -d --build
```

- İlk açılışta imajlar indirilip derlenir (birkaç dakika).
- `sumo-bridge`, Spark'ın hazırlanması için `BRIDGE_START_DELAY` saniye bekler, sonra `main_surge` senaryosunu adaptif modda çalıştırır.
- Grafana: http://localhost:3000 (kullanıcı `admin`, şifre `.env` içindeki `GRAFANA_PASSWORD`)
- Durdurmak için: `docker compose down`

## Deneyler

3 senaryo x 3 seed x 2 kontrol modu = 18 koşu. Aynı ağ, aynı rota dosyaları, aynı süre (3600 sn) ve aynı seed'ler iki modda da kullanılır.

```
docker compose run --rm sumo-bridge bash scripts/run_experiments.sh
```

Sonuçlar `output/<run_id>/` (tripinfo, summary, raw.csv, control_log.csv) ve `results/` (özet tablolar ve grafikler) altına yazılır.
Yalnızca özet için: `docker compose run --rm sumo-bridge python tools/summarize.py`

| Senaryo       | Açıklama                                                          |
| ------------- | ----------------------------------------------------------------- |
| `normal`      | Dengeli rastgele arka plan trafiği                                |
| `main_surge`  | 900-2700. saniyeler arasında K1 → K3 ana yönünde ani talep artışı |
| `side_inflow` | Aynı aralıkta K2'nin yan yolundan ana caddeye yüksek katılım      |

## Eşik mantığı (`config/control.json`)

- Seviye: 30 sn'lik penceredeki ortalama kuyruk (`avg_queue`) `medium_threshold` altındaysa düşük, `high_threshold` altındaysa orta, değilse yüksek.
- Eşikler `tools/calibrate.py` ile normal trafiğin 90. ve 99. yüzdeliğinden hesaplanır.
- Hysteresis: seviyeden inmek için değerin eşiğin `hysteresis` kadar altına düşmesi gerekir.
- Ardışık pencere: hedef plan `consecutive_windows` pencere üst üste aynı kalmadan geçiş yapılmaz.
- Minimum kontrol aralığı: bir kavşakta iki plan değişikliği arasında en az `min_control_interval_s` saniye.
- Yön: yan yolun kuyruğu ana yönün `direction_ratio` katını aşarsa yan yol planı (`side_*`), aksi halde ana yön planı (`main_*`).
- Planlar (`sumo/gen_tls_programs.py`): `fixed` (sabit zamanlı temel plan), `main_medium`, `main_high`, `side_medium`, `side_high`.

## Başka bir ağ ile kullanım

1. OpenStreetMap'ten bölgeyi dışa aktar, `netconvert` ile `sumo/network/berlin.net.xml` yerine yeni ağı üret (veya `config/control.json` → `sim.net_file`).
2. `sumo/find_tls.py` ile kavşakları bul, `config/intersections.json`'a K1-K3 olarak yaz.
3. `python3 sumo/gen_tls_programs.py && python3 sumo/gen_scenarios.py`
4. `python3 tools/calibrate.py --write`

## Klasör yapısı

```
bridge/      sumo-bridge (SUMO <-> Kafka)
decision/    eşik tabanlı karar servisi
spark/       Spark Structured Streaming KPI işi
infra/       ClickHouse şeması, Grafana datasource ve dashboard
sumo/        ağ, sinyal planları, senaryo üreticileri
config/      kavşaklar ve tüm kontrol/simülasyon parametreleri
tools/       kalibrasyon, sonuç özeti, geliştirme için KPI üreticisi
analysis/    sonuç analizi
scripts/     deney koşucusu, .env yardımcısı
docker/app/  sumo-bridge ve decision-service imajı
```

## Veri kaynağı ve üçüncü taraf yazılımlar

- Harita: © OpenStreetMap katkıcıları, ODbL lisansı (Berlin, Prenzlauer Berg/Pankow bölgesi)
- Trafik talebi: SUMO `randomTrips.py` ile sentetik ve seed'li olarak üretilmiştir (gerçek sayım verisi kullanılmamıştır)
- Eclipse SUMO 1.29 (TraCI, sumolib), Apache Kafka 3.9, Apache Spark (Structured Streaming), ClickHouse 24.8, Grafana 11.4, kafka-python, matplotlib

## Deney sonuçları

3 senaryo × 3 seed × 2 mod, her koşu 3600 sn. Değerler 3 seed ortalamasıdır (2. tur ayarları).

| Senaryo     | Ort. bekleme sabit (sn) | Ort. bekleme adaptif (sn) | Değişim         |
| ----------- | ----------------------- | ------------------------- | --------------- |
| normal      | 28.72                   | 26.10                     | %9.1 daha iyi   |
| side_inflow | 25.93                   | 25.04                     | %3.4 daha iyi   |
| main_surge  | 56.14                   | 97.93                     | %74.4 daha kötü |

Ayrıntılı tablolar ve grafikler `results/` klasöründe. 1. tur sonuçları `results_ilk_tur/`, minimum kontrol aralığı 300 sn denemesi `results_tur3/` klasöründe.
