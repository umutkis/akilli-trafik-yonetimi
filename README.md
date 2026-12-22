# akilli-trafik-yonetimi
Üç bağlantılı kavşakta trafik yoğunluğunu gerçek zamanlı analiz ederek eşik tabanlı karar mekanizmasıyla trafik ışıklarını yöneten adaptif trafik kontrol sistemi. Ayrıca MAPPO algoritmasıyla sinyal optimizasyonu ve performans karşılaştırması yapılmaktadır.

## Threshold Controller

Bu dizinde producer yerel makinede çalışır. Kafka, iki Spark işi, ClickHouse ve controller Compose içindedir. Producer Dockerfile'ı, Grafana yapılandırması ve yolculuk sonuçlarını yazan modül bu sürümde bulunmuyor. MAPPO bu akışa dahil değil.

### Kurulum ve başlatma

Proje kökünde çalışın. Var olan `.env` dosyasını koruyun. Yeni kurulumda `.env.example` üzerinden `.env` oluşturup `CLICKHOUSE_PASSWORD` tanımlayın. Compose parola değerini bu dosyadan okur. Yerel producer ortam değişkenlerini kabuktan okur.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt eclipse-sumo==1.29.0
python -m unittest discover -s controller -v
docker compose config --quiet
docker compose up -d clickhouse
```

SUMO ve duarouter zaten PATH içindeyse eclipse-sumo kurulumu atlanabilir. Yeni ClickHouse volume'unda 01–06 otomatik çalışır. Mevcut volume'da 01–03 hazırsa ClickHouse başladıktan sonra aşağıdaki komutla 04–06'yı uygulayın. Tablolar korunur ve ilgili görünümler güncellenir.

```bash
cat clickhouse/init/0[456]*.sql | docker compose exec -T clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery'
docker compose up -d --build
docker compose logs -f controller spark spark-metrics
```

`Controller ready` satırını ve her iki Spark işinin başladığını kontrol edin. Ctrl+C ile log takibinden çıkın. İlk abonelik güncel ofsetten başlar. Producer'ı en son başlatın.

```bash
python scripts/generate_routes.py surge --seed 42
export PRODUCER_SINK=kafka KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:29092
export STEP_DELAY_S=0.5 SIM_END_S=900
CONTROL_MODE=fixed python producer/producer.py surge --seed 42
CONTROL_MODE=threshold python producer/producer.py surge --seed 42
```

Her koşunun başında yazılan UUID'yi kaydedin. Producer 1 saniyelik simülasyon adımı kullanır. Compose içinde adres `kafka:9092` olur. Özel topic adları kullanılıyorsa aynı değişkenleri yerel kabuğa da aktarın.

## Karar akışı

- Spark, `traffic.metrics` üzerinden ölçüm gönderir. Her `run_id` ve `junction_id` çifti bağımsızdır. Sürekli tek controller örneği çalıştırın.
- Varsayılan eşikler düşük için 5'in altı, orta için 5 dahil 10 hariç, yüksek için 10 ve üzeridir. İki ardışık tam pencerede yüksek kalan ve en az 3 araç önde olan yön öncelik alır. Dengede yeni öncelik verilmez.
- `signal.plans` üzerinden fixed, favor_x veya favor_y seçilir. Mevcut sinyal programlarının süreleri `sumo_network/signal_plans.json` içinde tanımlıdır. Controller ışık fazını doğrudan değiştirmez.
- `signal.applied` mesajı uygulamayı doğrular. Başarılı değişiklikten sonra 80 simülasyon saniyesi boyunca sayaçlar sıfırlanır. Ardından iki tam pencerede öncelikli kuyruk 7'nin altındaysa ve karşı yön öncelik kazanmamışsa sabit plana dönülür.
- Bekleyen karar varsayılan olarak 120 gerçek saniye sonra zaman aşımına uğrar. Önerilen adım gecikmesi 0,5 gerçek saniyedir. SUMO adımı 1 simülasyon saniyesi olarak kalır. Üretici, teslim anında 30 simülasyon saniyesinden eski komutları reddeder. Gecikme yüksekse iki modda da aynı adım gecikmesini artırın.
- Durum bellekte tutulur. Servis yeniden başlarsa veya yanıt zaman aşımından sonra ulaşırsa gerçek planla yerel durum ayrışabilir. Bu koşuyu kontrol edin ve gerekirse yeni UUID ile tekrarlayın. Kafka ve ClickHouse işlemleri tek bir transaction değildir.

## Doğrulama ve deneyler


Önce `gold_experiment_metrics` ile kuyruk, hız ve ölçüm sayısını kontrol edin. Karar kayıtlarında aynı karar için bir requested satırı ve sonuç satırı bulunabilir. Her karar için sonuç geldiğini kontrol edin.

```sql
SELECT run_id, scenario, seed, control_mode, measurement_count, avg_queue_per_junction
FROM traffic_db.gold_experiment_metrics;

SELECT run_id, decision_id, groupUniqArray(status) AS statuses
FROM traffic_db.signal_decisions FINAL
GROUP BY run_id, decision_id;
```

### Yolculuk sonuçları

Mevcut producer aşağıdaki iki dosyayı henüz üretmiyor. Bu dosyalar olmadan yolculuk bazlı karşılaştırma boş kalır. Producer entegrasyonu tamamlandığında her koşu için şu dosyaları proje kökündeki `results/` dizinine yazın.

- `trips_<UUID>.jsonl` içinde yola çıkan her araç için bir JSON satırı gerekir. Alanlar `run_id, vehicle_id, depart_s, arrival_s, duration_s, waiting_s, stop_count, completed`. Bitmeyen yolculuklarda varış ve süre null olabilir.
- `summary_<UUID>.json` alanları `run_id, scenario, seed, control_mode, requested, completed, unfinished, not_departed`. Yola çıkamayanlar yalnız özette sayılır.

Koşu bittikten sonra KOSU_UUID yerine gerçek kimliği ve gözlem süresini girin.

```bash
docker compose exec controller python main.py --import-run KOSU_UUID --seconds 900
```

DBeaver'da sorguları ayrı çalıştırın.

```sql
SELECT run_id, status, count()
FROM traffic_db.signal_decisions FINAL
GROUP BY run_id, status;

SELECT * FROM traffic_db.gold_signal_latency;
SELECT * FROM traffic_db.gold_run_results;
SELECT * FROM traffic_db.gold_experiment_comparison;

SELECT scenario, uniqExact(seed) AS seeds,
       avg(wait_gain_pct) AS mean_wait_gain_pct,
       avg(queue_gain_pct) AS mean_queue_gain_pct,
       avg(throughput_gain_pct) AS mean_throughput_gain_pct
FROM traffic_db.gold_experiment_comparison
GROUP BY scenario;
```

900 adım ve üç kavşakta koşu başına 2.700 tekil Silver ölçümü beklenir. Karşılaştırmadan önce eksik koşuları ve yinelenen denemeleri kontrol edin. Aynı senaryo, seed, süre, istenen araç sayısı ve aynı rotayla iki modu eşleştirin. Sorgu rota dosyasının içeriğini kontrol etmez. Tekrarlı koşularda mod içi ortalama alınır. Pozitif yüzde iyileşmedir. Referans sıfırsa oran NULL olur.

Yolculuk, bekleme ve duruş ortalamaları tamamlanan araçları kapsar. Bitmeyen ve yola çıkamayan araçları ayrıca raporlayın. Gecikme, pencereyi kapatan ölçümün üretimi ile uygulama doğrulaması arasındaki süredir. Sabit modda uygulama kararı beklenmez.

Üç senaryo (normal, surge, side_heavy), üç seed (42, 43, 44) ve iki mod toplam 18 deney oluşturur. MAPPO bu pakete dahil değildir.
