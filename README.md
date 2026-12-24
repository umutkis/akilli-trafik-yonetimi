# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Üç bağlantılı sinyalize kavşakta (Hewlett Veterans Memorial Triangle, New York) trafik yoğunluğunu gerçek zamanlı analiz eden ve ışık planını eşik tabanlı kurallarla seçen bir prototip. Sistem, sabit zamanlı kontrolle karşılaştırılır. Makine öğrenmesi veya pekiştirmeli öğrenme kullanılmaz.

![Sistem mimarisi](docs/mimari.png)

## Nasıl çalışır?

1. **SUMO** simülasyonu çalışır. **Producer**, TraCI ile her simülasyon saniyesinde üç kavşağın ölçümünü okuyup Kafka'ya yazar (`traffic.raw`).
2. **Spark Structured Streaming** iki iş çalıştırır. Birincisi ham mesajları ClickHouse'a (Bronze) yazar. İkincisi 5 saniyelik simülasyon penceresi üzerinden kuyruk, bekleme, hız ve doluluk ortalamalarını hesaplayıp `traffic.metrics` konusuna gönderir.
3. **Threshold Controller** pencereleri okur. Bir yön art arda iki pencerede yüksek yoğunlukta kalırsa `favor_x` veya `favor_y` planını, rahatlayınca `fixed` planını `signal.plans` konusuna yazar.
4. Producer kararı **bir sonraki ışık çevriminin başında** uygular. Aktif programı, faz süresini ve sonraki değişim zamanını SUMO'dan doğruladıktan sonra sonucu `signal.applied` konusuna bildirir.
5. **ClickHouse** ham veriyi, kararları ve araç yolculuk sonuçlarını saklar. **Grafana** canlı durumu ve koşu özetlerini gösterir.

Karar, Spark içinde değil ayrı bir serviste verilir. Analiz ve karar katmanları birbirinden bağımsızdır.

## Gereksinimler

- Docker Desktop (Compose v2)
- Python 3.9 veya üstü (yalnızca `scripts/run_experiments.py` için, ek paket gerekmez)

SUMO, Python kütüphaneleri ve Spark Docker imajlarının içindedir. Bilgisayara ayrıca SUMO kurmak gerekmez. Rota dosyaları depoda hazır gelir.

## Kurulum

Proje kökünde çalışın.

**1. Ayar dosyasını oluşturun.** Yeni kurulumda `.env.example` dosyasını `.env` olarak kopyalayıp iki parolayı doldurun. Gerçek parolalar depoya konmaz, `.env` Git'e alınmaz.

```bash
cp .env.example .env
```

(Windows PowerShell'de: `Copy-Item .env.example .env`)

`.env` içinde şu iki satırı doldurun:

```
CLICKHOUSE_PASSWORD=...
GRAFANA_PASSWORD=...
```

Diğer değerler (topic adları, eşikler, adres bilgileri) varsayılanlarıyla çalışır. Hepsi `.env` ile değiştirilebilir.

**2. Altyapıyı başlatın.**

```bash
docker compose up -d --build
```

İlk kurulum birkaç dakika sürer. Kafka, topic'ler, iki Spark işi, ClickHouse, Threshold Controller ve Grafana ayağa kalkar. ClickHouse tabloları ve görünümleri (`clickhouse/init/01-06`) ilk açılışta otomatik oluşur. Durumu kontrol edin:

```bash
docker compose ps
docker compose logs controller --tail 3
```

`Controller ready` satırı görünmelidir. Grafana: <http://localhost:3001> (kullanıcı `admin`, parola `.env` içindeki `GRAFANA_PASSWORD`). Panel: **Dashboards → Trafik Sinyal Kontrolü**.

> **Mevcut bir ClickHouse volume'u varsa:** `01-03` hazırsa yeni tabloları bir kez uygulayın. Tablolar korunur, veri silinmez.
>
> ```bash
> docker compose exec clickhouse sh -c 'for f in /docker-entrypoint-initdb.d/0[456]*.sql; do clickhouse-client --user $CLICKHOUSE_USER --password=$CLICKHOUSE_PASSWORD --multiquery < $f; done'
> ```

## Deneyleri çalıştırma

Deneyler 3 senaryo × 3 seed (42, 43, 44) × 2 mod = **18 koşu**. Her koşunun ayrı bir `run_id` (UUID) değeri vardır. Her iki modda da aynı rota dosyası, aynı süre (900 simülasyon saniyesi) ve aynı hız ayarı kullanılır.

```bash
python scripts/run_experiments.py fixed
python scripts/run_experiments.py threshold
```

Her mod yaklaşık 70 dakika sürer. Simülasyon, controller yanıtının koşu bitmeden ulaşması için 0,5 gerçek saniye/adım hızında çalışır (`STEP_DELAY_S`). Betik her koşudan sonra şunları yapar:

- Ham kayıt sayısını doğrular (900 adım × 3 kavşak = 2.700).
- Araç yolculuk sonuçlarını `trip_results` ve `run_summary` tablolarına yükler.
- Koşuyu `results/experiments_log.csv` dosyasına yazar.

Önceden tamamlanmış (senaryo, seed, mod) kombinasyonları atlanır. Zorla tekrarlamak için `--force` kullanılır. Betik kesilirse aynı komutla kaldığı yerden devam eder.

Tek bir koşu çalıştırmak için:

```bash
CONTROL_MODE=threshold STEP_DELAY_S=0.5 docker compose --profile sim run --rm producer surge --seed 42
```

(Windows PowerShell'de: `$env:CONTROL_MODE="threshold"; $env:STEP_DELAY_S="0.5"` yazıp ardından `docker compose --profile sim run --rm producer surge --seed 42`.)

## Senaryolar

Üç senaryo aynı ağ üzerinde hem sabit hem eşik tabanlı kontrolle çalıştırılır. Talep sentetik ve tekrarlanabilir biçimde üretilir (`sumo_network/scenarios/scenarios.json`).

| Senaryo | Açıklama | İstenen araç (seed 42 / 43 / 44) |
|---|---|---|
| `normal` | Ana yönlerde orta, yan yollarda düşük talep | 187 / 174 / 202 |
| `surge` | Ana yönlerde 300-600. saniyeler arasında ani talep artışı | 214 / 217 / 245 |
| `side_heavy` | Yan yollardan yüksek katılım | 132 / 122 / 140 |

Rota dosyaları (`*_s42.rou.xml`, `*_s43.rou.xml`, `*_s44.rou.xml`) depoda hazır gelir. Yeniden üretmek için SUMO'nun `duarouter` programı gerekir:

```bash
python scripts/generate_routes.py normal --seed 42
```

Betik, istenen araç sayısı ile rotası bulunan araç sayısını karşılaştırır ve kayıpları `*.report.json` dosyasına yazar. `duarouter` bilinmeyen bir yol adında hata vermeden sahte rota üretebildiği için kontrol, rotanın istenen başlangıç ve bitiş yoluyla eşleşip eşleşmediğine de bakar.

## Sinyal programları

Her kavşakta aynı faz sırası, sinyal dizileri ve 4 saniyelik sarı süreleriyle üç program yüklüdür. Çevrim süresi 80 saniyedir, yalnızca yeşil süreler değişir (`sumo_network/signal_plans.json`).

| Program | Anlamı |
|---|---|
| `fixed` | Her yöne eşit süre. Başlangıç programı. |
| `favor_x` | X yönüne uzun yeşil |
| `favor_y` | Y yönüne uzun yeşil |

`scripts/build_tls.py` bu üç programı ağ dosyasındaki fazlardan üretir. X ve Y şerit grupları `spark_streaming/lane_groups.json` içinde tanımlıdır. Bunlar şerit bazlı yaklaşık talep ölçümüdür.

## Karar mantığı

Eşikler `.env` üzerinden ayarlanır (varsayılan değerler):

| Parametre | Değer | Anlamı |
|---|---|---|
| `LOW_THRESHOLD` | 3 | Kuyruk bunun altındaysa yoğunluk düşük |
| `HIGH_THRESHOLD` | 6 | Kuyruk bu değer ve üstündeyse yoğunluk yüksek, arasında orta |
| `MIN_DIFFERENCE` | 2 | Öncelik için yönler arası en az fark |
| `REQUIRED_WINDOWS` | 2 | Art arda gereken pencere sayısı |
| `EXIT_THRESHOLD` | 4 | Öncelikli yön bunun altına inerse `fixed`'e dönülür (histerezis) |
| `COOLDOWN_S` | 80 | Başarılı değişimden sonra yeni değişim için en az simülasyon saniyesi |

Önceki değerler 10/5/3/7 idi. Işığın önündeki şeritler kısa olduğu için kuyruk grup başına en fazla birkaç araca ulaşabiliyor ve 10'luk eşik neredeyse hiç aşılmıyordu.

Bekleyen karar 120 gerçek saniye içinde yanıt almazsa zaman aşımına uğrar. Producer, 30 simülasyon saniyesinden eski veya başka koşuya ait komutu reddeder. Sabit modda gelen komut uygulanmaz.

## Mesaj akışı

| Topic | Üretici | Tüketici | İçerik |
|---|---|---|---|
| `traffic.raw` | Producer | Spark (iki iş) | Saniyelik kavşak ölçümü (şerit ayrıntılarıyla) |
| `traffic.metrics` | Spark | Controller | 5 sn pencere özeti |
| `signal.plans` | Controller | Producer | Plan kararı |
| `signal.applied` | Producer | Controller | Uygulama sonucu |

Mesaj anahtarı `run_id|junction_id` biçimindedir.

`signal.plans` alanları: `decision_id, run_id, junction_id, window_end_s, source_emit_ts_ms, decided_ts_ms, plan_id (fixed|favor_x|favor_y), reason`.

`signal.applied`, karar alanlarına şunları ekler: `status (applied|failed|rejected), status_detail, applied_ts_ms, applied_sim_s, actual_plan_id`. Başarı yalnızca SUMO'da doğrulandıktan sonra bildirilir.

## Sonuçlar

18 koşunun (3 senaryo × 3 seed × 2 mod) hepsi tamamlandı ve her birinde 2.700 ham ölçüm kaydedildi. Tabloda pozitif değer iyileşmedir (fixed'e göre yüzde değişim, üç seed ortalaması).

| Senaryo | Bekleme | Seyahat | Duruş | Kuyruk | Hız | Throughput |
|---|---|---|---|---|---|---|
| `normal` | +5,3 % | 0,0 % | +1,0 % | +5,3 % | +6,6 % | +3,7 % |
| `surge` | **+23,5 %** | **+14,9 %** | +15,0 % | **+20,5 %** | +28,9 % | +7,2 % |
| `side_heavy` | -2,3 % | -2,4 % | -2,6 % | +0,5 % | +1,6 % | +2,3 % |

![Senaryo bazında ortalama iyileşme](docs/sonuc_iyilesme.png)

![Koşu bazında bekleme süresi](docs/sonuc_bekleme.png)

- **surge:** Üç seed'in hepsinde belirgin iyileşme var (bekleme %17 ile %28 arası). Adaptif kontrolde daha fazla araç yolculuğunu bitirdi.
- **normal:** Karışık. Seed 42 ve 44'te iyileşme, seed 43'te küçük kötüleşme var. Fark seed'ler arası değişimle aynı büyüklükte.
- **side_heavy:** Fayda yok. Seed 43 ve 44'te controller hiç karar üretmedi (sonuçlar fixed ile aynı), seed 42'de bekleme %6,8 arttı.
- **Sistem:** 48 karardan 43'ü uygulandı ve SUMO'da doğrulandı. 5 karar simülasyon bittikten sonra ulaştığı için reddedildi. Uçtan uca gecikme koşu ortalaması olarak 20 ile 30 sn arasında, ortalama yaklaşık 25 sn.

Seed bazında ayrıntılı tablolar ve yorum proje raporunda yer alır.

## Sonuçları inceleme

Grafana panelinde canlı durumun yanında **koşu özeti**, **fixed/threshold karşılaştırması**, **uçtan uca gecikme** ve **karar durumu** panelleri bulunur. Aynı bilgiler SQL ile de alınabilir:

```sql
SELECT * FROM traffic_db.gold_run_results;
SELECT * FROM traffic_db.gold_experiment_comparison;
SELECT * FROM traffic_db.gold_signal_latency;

SELECT scenario, uniqExact(seed) AS seeds,
       avg(wait_gain_pct) AS mean_wait_gain_pct,
       avg(travel_gain_pct) AS mean_travel_gain_pct,
       avg(queue_gain_pct) AS mean_queue_gain_pct,
       avg(throughput_gain_pct) AS mean_throughput_gain_pct
FROM traffic_db.gold_experiment_comparison
GROUP BY scenario;
```

Pozitif yüzde iyileşme demektir. Her koşuda 2.700 tekil ölçüm ve 540 pencere beklenir.

Yolculuk bekleme, süre ve duruş ortalamaları yalnızca **tamamlanan araçları** kapsar. Simülasyon sonunda yolda kalan ve hiç yola çıkamayan araçlar `run_summary` tablosunda ayrıca sayılır (`unfinished`, `not_departed`). Karşılaştırmayı yorumlarken bu sayılara da bakılmalıdır. Duruş sayısı, aracın beklemeye giriş sayısıdır.

## Bilinen sınırlamalar

- **Kuyruk ölçümü kısa şeritle sınırlıdır.** Kuyruk yalnızca ışığın hemen önündeki şeritlerde sayılır. Geriye taşan kuyruk görünmez.
- **`side_heavy` senaryosunda A kavşağı darboğazdır.** Yan yoldan gelen araçlar A'nın kırmızısında birikir. Kuyruk ölçüm şeritlerinde eşiği aşmadığı için controller çoğu koşuda devreye girmez ve bu senaryoda iyileşme görülmez.
- **Karar anında uygulanmaz.** Plan değişimi bir sonraki çevrim başında yapılır, bu da uçtan uca gecikmeye en fazla bir çevrim (80 sn) ekler.
- Controller durumu bellektedir. Servis yeniden başlarsa veya yanıt zaman aşımından sonra gelirse yerel durumla gerçek plan ayrışabilir. Böyle bir koşu yeni bir `run_id` ile tekrarlanmalıdır.
- Gerçek zamana yakın yavaşlatma (`STEP_DELAY_S`) her iki modda aynı kullanılmalıdır.

## Başka bir yol ağıyla kullanım

Kod, ağ dosyasından ve yapılandırmadan okuyacak şekilde ayrılmıştır. Yeni bir bölge için aşağıdaki adımlar izlenir. Bu akış yalnızca Hewlett ağıyla denenmiştir. Ağ üretimi ve rota betikleri için bilgisayarda SUMO kurulu olmalıdır.

1. **Harita:** `OSM_BBOX` ve `OSM_OUT` değerlerini verip `python scripts/download_osm.py` çalıştırın. Çıkan `.osm` dosyasını SUMO ağına dönüştürün:

   ```bash
   netconvert --osm-files sumo_network/osm/hewlett.osm --output-file sumo_network/hewlett.net.xml --proj.utm --output.street-names --tls.default-type actuated --geometry.remove --roundabouts.guess --ramps.guess --junctions.join --tls.join --tls.guess-signals --keep-edges.by-vclass passenger --remove-edges.isolated
   ```

   Compose kurulumu `sumo_network/hewlett.net.xml` adını beklediği için dosya adlarını koruyun.
2. **Kavşak kimlikleri:** Yeni trafik ışığı kimliklerini `.env` içinde `TLS_IDS` olarak virgülle ayırarak yazın. Deney betiği (`run_experiments.py`) koşu başına üç kavşak bekler.
3. **Sinyal planları:** `sumo_network/signal_plans.json` dosyasında her kimlik için `fixed`, `favor_x` ve `favor_y` yeşil sürelerini tanımlayın, ardından `python scripts/build_tls.py` çalıştırın.
4. **Yön grupları:** `spark_streaming/lane_groups.json` dosyasında her kavşağın X ve Y şeritlerini tanımlayın.
5. **Talep:** `sumo_network/scenarios/scenarios.json` dosyasındaki başlangıç ve bitiş yollarını yeni ağa göre yazın (`python scripts/list_edges.py` yardımcı olur), sonra her senaryo ve seed için `python scripts/generate_routes.py <senaryo> --seed <N>` çalıştırın.
6. **Panel:** `grafana/dashboards/traffic.json` kavşakları A, B ve C olarak kimliğin son hanelerinden tanır. Sorgulardaki bu kalıpları yeni kimliklere göre güncelleyin.
7. `docker compose up -d --build` ile imajları yeniden oluşturun (`lane_groups.json` Spark imajının içindedir).

## Testler

```bash
python -m unittest discover -s controller -v
docker compose config --quiet
```

## Proje yapısı

```
producer/         SUMO + TraCI, Kafka üretici, sinyal uygulayıcı, yolculuk çıktısı (Docker)
spark_streaming/  Bronze ve 5 sn pencere işleri (Docker)
controller/       Eşik tabanlı karar servisi ve testleri (Docker)
clickhouse/init/  Bronze, Silver, Gold, karar ve yolculuk tabloları
grafana/          Veri kaynağı, panel yükleyici ve panel tanımı
sumo_network/     Ağ, sinyal programları, senaryolar ve rota dosyaları
scripts/          Ağ/rota/program üretimi ve deney betiği
docs/             Mimari diyagram ve sonuç grafikleri
results/          Koşu çıktıları (Git'e alınmaz)
```

## Veri kaynakları ve kütüphaneler

- Yol ağı: © OpenStreetMap katkıcıları (ODbL), OSM API ile indirilen bölge, SUMO `netconvert` ile dönüştürülmüştür.
- Eclipse SUMO 1.29.0 (TraCI, `duarouter`), Apache Kafka 3.8, Apache Spark 3.5.3, ClickHouse 25.8, Grafana 12.3.
- Python: `kafka-python`, `traci`, `sumolib`.
