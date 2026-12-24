# Hewlett trafik yönetimi

Üç kavşağın ışık sürelerini aynı araç rotaları üzerinde karşılaştırır. Ders deneyi sabit zamanlı kontrol (Fixed) ve kuyruk eşiğine göre karar veren Threshold ile çalışır. Makine öğrenimi içeren MAPPO ayrı bir Compose profili ve ek deneydir.

## Çalıştırma

Docker Desktop veya Docker Engine ve Compose v2 gerekir. Proje kökünde ilk kurulumda `.env.example` dosyasını `.env` olarak kopyalayın. Var olan `.env` dosyasını koruyun. CLICKHOUSE_PASSWORD ve GRAFANA_PASSWORD için farklı yerel parolalar girin. Grafana parolası boşsa ilk kurulum ClickHouse parolasını kullanır. İlk derleme internet erişimi gerektirir.

```sh
cp -n .env.example .env
# Parolalari doldurduktan sonra
sh scripts/demo.sh threshold normal 42
```

[Grafana'yı açın](http://localhost:3000/d/traffic-live/hewlett?kiosk) ve admin kullanıcı adıyla giriş yapın. Paneller beş saniyede bir yenilenir. Gerektiğinde tarih aralığını koşunun saatine genişletin. Son koşu kartı en son mesaj gönderen koşuyu izler. Sunum için tek koşu çalıştırın.

| Komut | İşlev |
| --- | --- |
| `sh scripts/demo.sh fixed normal 42` | Sabit zamanlı referans |
| `sh scripts/demo.sh threshold surge 42` | Ani yoğunlukta kuyruk kontrolü |
| `sh scripts/demo.sh mappo side_heavy 42` | Yan yol yoğunluğunda eğitilmiş Actor |
| `sh scripts/demo.sh compare` | Üç senaryo × üç seed × iki yöntem |
| `sh scripts/demo.sh all` | MAPPO dahil 27 koşu |
| `docker compose --profile mappo stop` | Verileri koruyarak servisleri durdurma |

Deneyler 4101, 4102 ve 4103 tohumlarını kullanır. Her grup tek rota dosyası üretir. Hızlı deneme için `STEP_DELAY_S=0.02 sh scripts/demo.sh all` kullanılabilir. Simülasyon adımı bir saniye, pencere beş saniye, çevrim 80 saniye, koşu 900 saniyedir. Hızlandırmada Spark bekleme süresi aşılırsa SYNC_TIMEOUT_S değerini artırın. Bekleme sınırı aşılmış deneyleri yeniden çalıştırın.

## Veri akışı

```mermaid
flowchart LR
  S[SUMO ve TraCI] -->|traffic.raw| K[Kafka]
  K --> B[Spark Bronze] --> C[(ClickHouse)]
  K --> M[Spark 5 saniye] -->|traffic.metrics| T[Threshold veya MAPPO]
  T -->|signal.plans| S
  S -->|signal.applied| T
  T --> C
  S -->|Yolculuk sonuçları| C
  C --> G[Grafana]
```

Üretici her saniye üç kavşağın ölçümlerini yayınlar. Bronze ham veriyi saklar. Silver tekrarları ayıklar. Gold görünümleri koşu, akış ve karar ölçümlerini birleştirir. Kafka anahtarı koşu ve kavşak kimliklerini birlikte taşır. İki denetleyici ayrı tüketici gruplarında yalnız kendi modunu işler.

- Fixed koşusunda komut üretilmez.
- Threshold iki ardışık pencerede yüksek kuyruk eşiği 10 ve yön farkı en az 3 olduğunda yoğun yöne öncelik verir. Kuyruk iki pencerede 7 altına inince sabit plana döner. Değişiklikten sonra 80 saniye bekler.
- MAPPO 75. saniyede son beş ölçümü ve kavşak kimliğini kullanır. En yüksek puanlı program 80. saniyenin ölçümünden sonra uygulanır. Eksik gözlem, geçersiz model veya gelmeyen komut için sabit plana döner. [Model ve testler](mappo/README.md).
- Programlar fixed, favor_x ve favor_y olarak tanımlıdır. TraCI programı, fazı ve ilk faz süresini doğrular. Komut ve yanıtlar decision_id ile eşleşir.

## Kayıtlı sonuçlar

- [Canlı deney tablosu](results/experiment_136bc6e7-290e-41a7-b462-41de894f207b.csv) üç yöntemin aynı rotalardaki 27 koşusunu içerir.
- [Model seçimi](mappo/runs/identity_300/best.json) ve [doğrulama geçmişi](mappo/runs/identity_300/validation.json) seçilen 75. güncellemeyi belgeler.
- [Bağımsız SUMO testi](mappo/runs/final_0075/summary.csv) 3001–3010 tohumlarıyla yürütüldü. Canlı Kafka deneyinden ayrı değerlendirilmelidir.

Yeni deneylerin ham yolculuk kayıtları, koşu özetleri ve ara modeller yerel klasörlerde kalır. Geçmiş deneyin doğrulama betiğini yeniden çalıştırmak için aynı koşuların JSONL dosyası ve ClickHouse verisi gerekir. Yeni kurulumda kendi deneyinizi çalıştırıp oluşan JSONL dosyasını kullanın.

## Deneyleri doğrulama

`results/` altında her koşuya ait summary ve trips dosyaları, toplu deneylerde ayrıca experiment_UUID.jsonl oluşur. Konsolda görünen gerçek dosya adını aşağıdaki komuta yazın. Doğrulama aynı ClickHouse veritabanında yapılır.

```sh
docker compose run --rm --no-deps --entrypoint python producer scripts/verify_live.py results/experiment_UUID.jsonl
```

CSV, rotaların SHA-256 değerlerini, üç kavşak için toplam 2.700 ölçümü, araç sayılarını ve uygulanabilir kararların geri bildirimini denetleyen betikten çıkar. after_end alanı koşu bittikten sonraki çevrime denk gelen istekleri sayar. İlk canlı deneydeki bu istekler kayıtlarda korunmuştur. Güncel denetleyici bitiş süresini okuyarak bu istekleri önler.

Yolculuk, bekleme ve duruş ortalamaları yalnız tamamlanan yolculukları kapsar. Ağda kalan ve yola çıkamayan araçlar ayrı gösterilir. Kuyruk kavşak başına ortalamadır. Akış tamamlanan araçların saatlik karşılığıdır. Karar gecikmesi pencere sonundaki ölçümden uygulama onayına kadardır ve simülasyonun çevrim beklemesini içerir. rows_per_s ilk üretim ile son kayıt arasındaki duvar saati üzerinden hesaplanır.

```sql
SELECT * FROM traffic_db.gold_stream_health;
SELECT * FROM traffic_db.gold_signal_latency;
SELECT * FROM traffic_db.gold_run_results;
SELECT * FROM traffic_db.gold_live_comparison;
```

Grafana karşılaştırması senaryo, tohum, süre ve talebe göre eşleştirir. Aynı ayarlı tekrarları ortalar. Rota içeriğinin eşitliği için deney CSV'sini kullanın. İyileşmede pozitif değer daha iyi sonucu gösterir.

## Bakım

Portlar varsayılan olarak yalnız localhost üzerinden Kafka 29092, ClickHouse 8123 ve 9000, Grafana 3000 şeklindedir. Çakışmada PORT_29092, PORT_8123, PORT_9000, GRAFANA_PORT değiştirilebilir. Önceki sürümden ayrı başlamak için yeni bir COMPOSE_PROJECT_NAME kullanın. Eski veritabanında 01–06 kuruluysa 07 görünümünü bir kez yükleyin.

```sh
docker compose exec -T clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery' < clickhouse/init/07_live.sql
docker compose --profile mappo logs --tail 40 controller mappo spark-metrics
```

Yeni Spark pencere şeması metrics_v2 dizinini kullanır. Önceden dolu Kafka üzerinde ilk başlangıçta eski ölçümler tekrar işlenebilir. Bağımsız bir Compose projesiyle temiz bir deney başlatın. Paket yalnızca seçili model kaydını içerir. Yeni eğitim için ayrı bir çıktı dizini kullanın.

Denetleyici testleri için proje kökündeki izole ortamda requirements.txt içeriğini kurup `python -B -m unittest discover -s controller -v` çalıştırın. Eğitim testlerinin ayrı ortamı mappo/README.md içinde açıklanmıştır.

## Yerel sunum

[Sunum.html](Sunum.html) kaydedilmiş verilerle çevrimdışı açılır. Senaryo, tohum ve ölçüt filtreleri vardır. MAPPO kutusu ek deneyi gösterir. Buradaki yüzdeler grup ortalamalarının oranıdır. Grafana ise eşleşen koşuların yüzdelerini ortalar.
