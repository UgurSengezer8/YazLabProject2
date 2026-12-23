# Simülasyon ve kontrol tarafı (A)

## Dosyalar
| Dosya | Görevi |
| --- | --- |
| `config/intersections.json` | K1, K2, K3 takma adları ve SUMO'daki gerçek TLS ID'leri |
| `config/control.json` | Simülasyon, plan oranları, eşikler, senaryolar ve seed'ler (kodda sabit değer yok) |
| `trafficlib/` | Ortak yardımcılar: config/.env okuma, ana/yan yön şerit ve faz tespiti |
| `sumo/gen_tls_programs.py` | Her kavşak için 5 plan üretir: fixed, main_medium, main_high, side_medium, side_high |
| `sumo/gen_scenarios.py` | normal, main_surge (ana yönde ani talep), side_inflow (K2 yan yolundan yüksek katılım) |
| `bridge/sumo_bridge.py` | SUMO'yu TraCI ile çalıştırır, `traffic.raw`'a yazar, `traffic.decision`'ı uygular, `traffic.applied`'a yazar |
| `decision/decision_service.py` | `traffic.kpi`'den eşik kararları: seviye, hysteresis, ardışık pencere, min. kontrol aralığı, yön |
| `tools/kpi_stub.py` | Sadece geliştirme için: Spark hazır olana kadar KPI üretir (teslimde Spark kullanılır) |
| `tools/calibrate.py` | Eşikleri normal trafiğin 90. ve 99. yüzdeliğinden hesaplar |
| `tools/summarize.py` | Koşuları özetler: `results/summary.csv`, `comparison.csv`, grafikler |
| `scripts/run_experiments.sh` | 3 senaryo x 3 seed x 2 mod = 18 koşu |

## Kafka mesajlarına eklenen alanlar (B tarafı için)
- `traffic.raw`: `queue_main`, `queue_side`, `active_plan`, `mode` alanları da var.
- `traffic.kpi`: karar servisi `avg_queue`, `avg_queue_main`, `avg_queue_side`, `window_end`, `max_src_wall_ts_ms` alanlarını okur.
  `window_end` sayı (sim saniyesi) ya da ISO zaman damgası olabilir. Spark pencereleri `sim_time` üzerinden kurulmalı.
- `traffic.applied`: uçtan uca gecikme `e2e_latency_ms = applied_wall_ts_ms - src_wall_ts_ms`.

## Çalıştırma
```
source .venv/bin/activate
python3 sumo/gen_tls_programs.py
python3 sumo/gen_scenarios.py
python3 bridge/sumo_bridge.py --scenario main_surge --seed 1 --mode fixed --no-kafka --gui
```
Uçtan uca (Kafka açıkken, üç ayrı terminalde):
```
python3 tools/kpi_stub.py            # Spark hazırsa bunun yerine Spark işi
python3 decision/decision_service.py
python3 bridge/sumo_bridge.py --scenario main_surge --seed 1 --mode adaptive
```
