# MAPPO simülasyon ortamı ve öğrenme algoritması

Proje kökünde MAPPO için ayrılmış Python 3.10 ortamını etkinleştir.
Testler CPU kullanır. Kafka ve Spark gerekmez.

```sh
source mappo/.venv/bin/activate
python -B -m unittest discover -s mappo/tests -v
```

Yeni kurulumda önce Python 3.10 ile ortamı oluştur.

```sh
python3.10 -m venv mappo/.venv
source mappo/.venv/bin/activate
python -m pip install -r mappo/requirements.txt
```

## Depodaki model ve sonuçlar

Seçili model `runs/identity_300/update_0075.pt` dosyasındadır. Canlı servis `actor_live.json` kullanır. İlk deneme ve tanılama klasörleri yalnızca geliştirme geçmişini açıklar. Bu klasörler, ara ağırlıklar ve tam eğitim geçmişi depoya dahil değildir. Yeni eğitimi ayrı bir klasörde başlatın.

Bağımsız testin 90 koşusunu proje kökünden yeniden üretmek için boş bir çıktı dizini seçin. Depodaki `scenarios.json` artık daha düşük talep içerir. Eski sonuçlar için eğitimdeki senaryo dosyası `SCENARIO_FILE` ile verilmelidir.

```sh
git show eac502d:sumo_network/scenarios/scenarios.json > /tmp/scenarios_yuksek.json
SCENARIO_FILE=/tmp/scenarios_yuksek.json python -B -m mappo.evaluate --checkpoint mappo/runs/identity_300/update_0075.pt --seeds 3001 3002 3003 3004 3005 3006 3007 3008 3009 3010 --output mappo/runs/final_repeat
```

## Eğitim sürecinde yaşananlar

Sayılar bu bilgisayardaki eğitim kayıtlarından alındı. İlk deneme ve tanılama klasörleri depoda yoktur. Eğitim ve doğrulama yüksek araç talebiyle yapıldı.

| Adım | Ne yapıldı? | Ne görüldü? |
|---|---|---|
| `first` | 8 girdi, 10 güncelleme, 30 koşu | C kavşağı 99 kararın 99'unda X yönünü seçti, A hiç Y seçmedi. Yan yolda bekleme Fixed'e göre ortalama %49,72 arttı |
| `diagnosis_0010` | 9 koşu yeniden üretildi, 12 müdahale koşusu eklendi | A'nın yan yolundaki kuyruğun çoğu sensör alanının dışındaydı |
| `sensor_pilot` | 3 yeni sensör ve yeni ödül, 1 güncelleme | Yeni gözlem ve ödül yapısı uçtan uca denendi. Performans için kullanılmadı |
| `identity_pilot` | Kavşak kimliği, 2 güncelleme | Düzenli doğrulama ve en iyi modeli kaydetme denendi |
| `identity_300` | 100 güncelleme, 300 koşu | En iyi doğrulama ödülü 75. güncellemede alındı |

### 1. İlk model tek plana takıldı

Eğitim hatasız bitti ama model işe yaramadı. C kavşağında 24 pencerede Y kuyruğu varken bile hep X seçildi. Sekiz girdi tek tek eğitim ortalamasına çekildiğinde de C'nin kararı değişmedi. Bu yüzden eğitimi uzatmadan önce nedeni araştırıldı.

### 2. Model asıl kuyruğu görmüyordu

A'nın yan yolundaki son şerit yalnızca 20,26 m. Bu şeritte ortalama 2,27 duran araç görünürken önceki iki kesimde 7,38 ve 28,97 araç bekliyordu. Bu araçlar ne gözlemde ne de ödülde vardı. İki yaklaşım kesimi ile B'nin bağlantı şeridi gözleme, iki yaklaşım kesimindeki duruşlar ödüle eklendi.

### 3. Aynı ağ üç farklı kavşağı ayırt edemiyordu

Actor ağırlıkları ortak, faz düzenleri ise farklı. Sadece C sabit plana alındığında yan yol beklemesi 110,02 saniyeden 89,22 saniyeye indi. Actor girdisine A, B ve C için üç sayılık kimlik eklendi.

### 4. Kuyruk iki kez cezalandırılıyordu

İlk ödülde kuyruk ve bekleme ayrı terimlerdi, oysa ikisi de aynı duran araçlardan hesaplanıyordu. Yeni ödülde tek duruş maliyeti ve varış sayısı kaldı.

### 5. Daha uzun eğitim daha iyi model vermedi

Doğrulama ödülü 5. güncellemede -1,30, 45'te 1,80, 60'ta 0,83, 75'te 1,88 ve 100'de 1,41 oldu. Son model yerine 75. güncelleme seçildi. 10. güncellemede A ve C bütün kararlarda sabit planı seçiyordu, yani takılma eğitimin başında yeniden görüldü. 75. güncellemede A 53 X ve 46 Y, C 50 sabit ve 49 Y kararı verdi.

### İlk model ile seçilen model

Aynı doğrulama seed'leri (2001-2003). Bekleme koşu ortalaması, araç sayıları üç koşunun toplamıdır.

| Senaryo | Bekleme (sn) | Tamamlanan | Yola çıkamayan |
|---|---:|---:|---:|
| normal | 109,17 → 99,00 | 675 → 740 | 110 → 118 |
| surge | 109,94 → 98,07 | 702 → 812 | 315 → 238 |
| side_heavy | 110,02 → 116,72 | 562 → 673 | 1 → 14 |

Sensör, kimlik, ödül ve eğitim süresi birlikte değişti. Kazancın ne kadarının hangisinden geldiği ayrı ayrı ölçülmedi. İki modelin ödülleri farklı formülle hesaplandığı için karşılaştırılmaz.

### Yüksek talepte kalan sorun

Bağımsız testte (3001-3010) MAPPO 30 eşleşmenin hepsinde Fixed'den fazla araç ulaştırdı. Bekleme normal ve surge'de azaldı, side_heavy'de 10 rotanın 10'unda arttı (ortalama %39,96). Bekleme yalnızca varan araçlardan hesaplandığı için varan araç grubunun değişmesi de bu ortalamayı etkiler.

### Güncel talepte sonuç

Depodaki düşük talep ve 6/3/2/4 eşikleriyle seed 5001-5010 üzerinde 90 koşu yapıldı. Model yeniden eğitilmedi. Fixed'e göre iyileşme:

| Senaryo | Threshold bekleme | Threshold throughput | MAPPO bekleme | MAPPO throughput |
|---|---:|---:|---:|---:|
| `normal` | +5,5 % | +2,0 % | +19,3 % | +6,0 % |
| `surge` | +12,1 % | +10,1 % | +28,5 % | +18,7 % |
| `side_heavy` | -1,6 % | +3,0 % | +40,6 % | +39,9 % |

MAPPO üç senaryoda da 10 rotanın 10'unda beklemeyi azalttı. Yan yoldaki kötüleşme bu talepte görülmedi. Koşular doğrudan SUMO üzerinde yapıldı, Kafka ve Spark gecikmesi yoktur. Seed 42-44 için 27 koşu daha vardır. Hepsi `runs/guncel_talep/runs.csv` dosyasındadır. `mappo.evaluate` varsayılan olarak 10/5/3/7 eşiklerini kullanır, bu koşularda `ThresholdController` 6/3/2/4 ile çağrıldı.

## Kavşak kimliği ve düzenli doğrulama

Yeni eğitimlerde paylaşılan Actor, 11 normalize trafik ölçümünün sonuna
A için `[1, 0, 0]`, B için `[0, 1, 0]`, C için `[0, 0, 1]` ekler.
Sıra `JUNCTIONS` ile belirlenir ve model kaydında saklanır. Actor girdisi
14, merkezi Critic girdisi 33 sayıdır. Kimlik normalizasyon veya belleğe
girmez. Actor hem karar verirken hem PPO güncellemesinde aynı sırayla ekler.
Gözlemler üç kavşak birlikte ve kayıt sırasıyla verilmelidir.
Eski 8 ve 11 girdili kayıtlar kendi mimarileriyle açılır.

İzole ortamda kısa deneme ve ardından aynı eğitimden devam etme örneği

```sh
python -B -m mappo.train --output mappo/runs/example_ids --updates 2 --validate-every 1
python -B -m mappo.train --output mappo/runs/example_ids --resume --updates 4
```

Varsayılan aralık 5 güncellemedir. Son güncelleme aralığa denk gelmese de
doğrulama yapılır. Eğitim kaldığı yerden devam ederken kayıtlı aralığı
kullanır. Tamamlanmış doğrulama tekrarlanmaz. Her tur 2001, 2002 ve 2003
seed’leriyle üç senaryoda toplam 9 SUMO koşusu çalıştırır. Bunlar eğitim
belleğine girmez. En yüksek olasılıklı plan seçilir ve eğitimdeki ölçekler
değişmez. Rotalar ilk doğrulamadaki rotalarla karşılaştırılır.

Eğitim klasöründeki dosyalar

- `schedule.json` doğrulama aralığını ve seed’leri içerir.
- `validation.json` her tur için 9 ham koşuyu, senaryo ortalamalarını
  ve genel ortalamaları saklar. Ödül ilk sabit çevrimi dışarıda bırakır.
  Diğer metrikler 900 saniyeyi kapsar. Kuyruk, önceki karşılaştırmalarla
  uyum için kavşak şeritlerinden hesaplanır. Genişletilmiş ödül ayrıca
  iki yaklaşım şeridini içerir.
- `best.json` ortalama toplam ödülü en yüksek güncellemenin dosya adını
  ve metriklerini tutar. Eşitlikte önceki kayıt korunur. Ağırlıklar ilgili
  `update_NNNN.pt` dosyasındadır. Eğitim son kayıttan devam eder.

Depodaki seçilmiş modeli yüklemek için

```python
import json
from pathlib import Path
from mappo.train import load

folder = Path("mappo/runs/identity_300")
best = json.loads((folder / "best.json").read_text())
model, stats, history = load(folder / best["checkpoint"])
```

Doğrulama model seçimi içindir. Nihai karşılaştırmada ayrı rotalar kullan.
Aşağıdaki bağımsız değerlendirme komutu fixed ve threshold yöntemlerini de
çalıştırır. Çıktısı ayrı bir dizine yazılır.

## Genişletilmiş sensörler ve ödül

Yeni eğitimler otomatik olarak 11 yerel ve 33 ortak girdi kullanır.
İlk sekiz alan aynı sırada kalır. Son üç alan beş saniyelik ortalama
duran araç sayılarıdır.

| Alan | Kavşak | SUMO şeridi |
|---|---|---|
| upstream_near_avg | A | -24137623#9_0 |
| upstream_far_avg | A | -1376113539#8_0 |
| connector_avg | B | -420358485#1_0 |

Başka kavşağa ait ek alanın ham değeri sıfırdır. Yapılandırılmış bir
şerit eksikse koşu hata verir. Yeni şeritlerin mevcut ölçüm alanlarıyla
çakışmadığı başlangıçta doğrulanır. A'daki iki yaklaşımın tamamında duran
araçlar sayılır. Bu araçlar aynı kesintisiz kuyruğun parçası olmayabilir.
B bağlantısı mevcut toplamın parçasıdır ve yalnızca ayrı bir gözlem kazanır.

Yeni eğitim ödülü `r = f × F / F_ref - w × W / W_ref` olarak hesaplanır.
F aralıktaki varış sayısıdır. W, üç kavşağın kontrol ettiği 14 şerit ile
A'nın iki ek şeridindeki araç-saniye toplamıdır. Bu 16 şerit dışındaki
duruşlar ve henüz yola çıkmamış araçlar W'ye dahil edilmez. Her saniye her
şerit bir kez sayılır. Kuyruk ortalaması ayrıca cezalandırılmaz.
`queue_avg` eski kavşak ölçümünü, `upstream_s` iki ek şeridin araç-saniye
toplamını, `waiting_s` genişletilmiş toplamı gösterir. Son 20 saniyede
yalnızca bu aralıktaki duruşlar ve varışlar kullanılır.

Yeni pilot `mappo/runs/sensor_pilot/update_0001.pt` dosyasındadır.
Ölçekleme için üç senaryoda 1000, tek güncelleme için 1001 kullanıldı.
Bu kayıt performans kıyaslaması için seçilmedi. İlk sekiz girdili modelin
ağırlıkları yeni boyutlara taşınmadı. Eski kayıtlar kendi veri düzenleri
ve ödülleriyle yüklenir. Eğitim 2001–2003 doğrulama seed'lerini atlar.

Doğrudan kullanımda yeni ortam için `TrafficEnvironment(extended=True)`
ve yeni model için `MAPPO(**IDENTITY_CONFIG["settings"])` kullanılır.
`IDENTITY_CONFIG` mappo.train içindedir. Eğitim betiği ortamın ağırlıklarını
ve ölçeklerini otomatik ayarlar. Tek başına ortamda ölçekler 1'dir.
Aşağıdaki eski API örnekleri sekiz girdili modeli gösterir.
Değişiklikler SUMO/TraCI ortamına aittir. Canlı kullanım öncesinde
Kafka ve Spark hattının da üç ek ölçümü aynı sırada üretmesi gerekir.

## Sensör ve karar incelemesi

İzole ortam etkin durumdayken proje kökünden çalıştır. Çıktı için yeni bir dizin seç.

```sh
python -B -m mappo.diagnose --validation mappo/runs/validation_0010 \
  --output mappo/runs/diagnosis_repeat
```

İlk incelemenin dosyaları `mappo/runs/diagnosis_0010/results` dizinindedir.
Betik, doğrulama kaydındaki model ve rota içeriklerini kontrol eder. Dokuz
koşudaki kararları ve yolculuk metriklerini yeniden üretir. Ardından
side_heavy için tek kavşağın planını değiştirip diğer iki kavşağın eski
eylemlerini korur. Model eğitilmez. Bu denemeler tanı amaçlıdır.

- `sensors.csv` her bağlantı için şerit uzunluğu ve üç planda G veya g
  durumundaki toplam süreyi gösterir. Geçiş hakkı önceliği ayrıca ölçülmez.
- `decisions.csv` karar anındaki ham girdileri, üç olasılığı ve seçilen planı
  içerir. `without_*` sütunları tek bir girdi eğitim ortalamasına ayarlandığında
  seçilen planı gösterir. Bu işlem nedensel bir önem ölçüsü değildir.
  A için son şerit ve önceki iki yol kesimindeki duran araçlar aynı 5 saniyelik
  pencerede ölçülür. Bu kesimler farklı araç gruplarına hizmet ederse betik durur.
- `runs.csv` içinde şerit ve kesim ortalamaları 900 saniyenin tamamını kapsar.
  `side_completed` rotası -24137623#2 kesiminden geçen ve hedefe ulaşan araçları
  sayar. `unassigned_s` X/Y grupları dışındaki duruşları araç-saniye olarak
  verir. `reward` ilk sabit çevrimden sonraki 11 eğitim ödülünün toplamıdır.

## Aşama 4 – Ayrı rotalarda doğrulama

Proje kökünde MAPPO sanal ortamı etkin olmalıdır. Örnek komut son modeli
ayrı bir klasöre yeniden değerlendirir. Mevcut sonuçlar üzerine yazılmaz.

```sh
python -B -m mappo.evaluate --checkpoint mappo/runs/identity_300/update_0075.pt \
  --seeds 2001 2002 2003 --output mappo/runs/validation_repeat
```

Öğrenme kapalıdır. Actor kayıtlı ölçeklerle her kavşakta en olası eylemi seçer.
Her senaryo ve seed için fixed, threshold ve mappo aynı araç ve rota listesiyle
900 saniye çalışır. Rota içerikleri farklıysa karşılaştırma durur. Doğrulama
seed'leri sonraki eğitim ve nihai test için kullanılmamalıdır.

Karşılaştırma yerel SUMO ve TraCI üzerinde yapılır. İlk 80 saniye sabittir.
ThresholdController her kavşakta varsayılan ayarlarıyla çalışır. Karar için
çevrim sınırından önce bitmiş tüm 5 saniyelik pencereler sırayla işlenir.
Sınırda biten pencere sonraki karara kalır. MAPPO son uygun pencereyi görür.
Planlar 80 saniyelik ortak sınırda uygulanır. Kafka, Spark ve iletim
gecikmeleri ölçülmez.

- `validation.json` model dosyasını, özet değerini, seed'leri ve süreyi tutar.
- `runs.csv` koşu başına ham metrikleri ve 11 çevrimin planlarını içerir.
  Her üçlü A, B, C sırasındadır. 0 fixed, 1 favor_x, 2 favor_y anlamına gelir.
- `pairs.csv` aynı rotadaki MAPPO sonucunu iki referansla ayrı karşılaştırır.
- `summary.csv` seed bazında iyileşmelerin aritmetik ortalamasını ve örneklem
  standart sapmasını verir. Pozitif sayı iyileşmedir. Sıfır referans için
  mutlak fark `absolute` birimiyle yüzdelerden ayrı tutulur.

Bekleme, süre ve duruş sayısı tamamlanan yolculukların SUMO tripinfo
alanlarından gelir. Kuyruk 2.700 kavşak ölçümünün ortalamasıdır. Hız araç
sayısıyla ağırlıklandırılır. Akış, tamamlanan yolculukların saatlik karşılığıdır.
`unfinished` bitiş anında ağdaki araç sayısıdır. `not_departed` talep edilen
araçlardan tamamlananlar ve ağda kalanlar çıkarılarak hesaplanır. Bu hesap,
koşuda varış dışı araç kaybı olmadığını varsayar.

## Aşama 3 – Model eğitimi

Komutları proje kökünde, `mappo/.venv` etkin durumdayken çalıştır.
İlk eğitim kayıtları `mappo/runs/first` dizinindedir. Aşağıdaki örnek
ayrı bir dizinde önce tek güncelleme yapar, sonra toplam 10 güncellemeye ulaşır.

```sh
python -B -m mappo.train --output mappo/runs/example --updates 1
python -B -m mappo.train --output mappo/runs/example --resume --updates 10
```

Yeni eğitim için mevcut bir klasörü kullanma. Devam ederken son tamamlanmış
güncelleme yüklenir. Yarım kalan güncellemenin üç koşusu yeniden yapılır.
Aynı dizinde eşzamanlı iki eğitim çalıştırma.

Her güncellemede normal, surge ve side_heavy birer kez çalışır.
1001'den başlayarak her güncellemede yeni bir rota seed'i kullanılır.
Örneğin 10 güncelleme 30 koşu ve 330 ortak karar adımı üretir.
Her güncelleme 33 adımı tek grupta 4 kez işler. PyTorch seed'i 7'dir.
42, 43 ve 44 karşılaştırma için ayrılmıştır. Doğrulama ve yeni test
koşuları için eğitimde kullanılan değerlerden farklı seed'ler seç.

İlk üç kalibrasyon koşusunda seed 1000 ve dönüşümlü planlar kullanılır.
Gözlem ortalaması ve standart sapması 99 yerel gözlemden hesaplanır.
Sabit alanların böleni 1 olur. Eğitim süresince ölçekler değişmez.
Yeni modelde W ve F tam çevrimlerdeki kendi ortalamalarına bölünür.
Varsayılan ağırlıklar bekleme ve varış sırasıyla `--weights 1 1` olarak
belirlenmiştir. Devam ederken ağırlıklar kayıttan gelir.

Her `update_NNNN.pt` dosyası Actor, Critic, iki Adam durumu, rastgele sayı
üreteci durumu, normalizasyon, alan sırası, eylem eşlemesi, ayarlar ve
geçmişi içerir. `history.json` içindeki her koşu, o güncellemeden önceki
politikanın örneklediği eylemleri gösterir. Duruş ve tamamlanma toplamları
900 saniyeyi kapsar. Ödül ilk 80 saniyeyi dışarıda bırakır.
Bu kayıtlar eğitim takibi içindir. Model seçimi ayrı doğrulama gerektirir.

Kayıtlı modeli kullanırken canlı gözlemi de aynı şekilde ölçekle.
Aşağıdaki örnekte `local` ortamdan alınan üç yerel gözlemdir.

```python
from pathlib import Path
from mappo.train import load, normalize

model, stats, history = load(Path("mappo/runs/identity_300/update_0075.pt"))
obs, _ = normalize(local, stats)
actions = model.predict(obs)
```

## Aşama 2 – İlk model

Paylaşılan Actor her kavşağın 8 girdisini 128 ve 128 nöronlu iki gizli
katmanda işler. Üç plan için kategorik dağılım üretir. Merkezi Critic 24
girdiyi 256 ve 128 nöronlu katmanlarla tek bir ortak değere dönüştürür.
Her iki ağda da Tanh kullanılır.

`model.act(local, state)` eğitim için planları örnekler, seçilen planların
log olasılıklarını ve ortak değeri döndürür. `model.predict(local)` ise
yalnızca Actor ile en olası planları seçer.

```python
from mappo.environment import TrafficEnvironment
from mappo.mappo import MAPPO

model = MAPPO()
env = TrafficEnvironment()
try:
    local, state, info = env.reset("normal", 101)
    done = False
    while not done:
        actions, logs, value = model.act(local, state)
        new_local, new_state, reward, done, info = env.step(actions)
        model.buffer.add(local, state, actions, logs, value, reward, done)
        local, state = new_local, new_state
    print(model.update())
finally:
    env.close()
```

Bellekte her adım için üç yerel karar ve tek ortak ödül tutulur. GAE
hesabı deney bitiminde sıfırlanır. Koşu devam ederken güncelleme yapılacaksa
son adımın döndürdüğü ortak durumu `model.update(next_state=state)` ile ver.
Güncellemeden sonra bellek temizlenir. Birden fazla koşu aynı güncellemede
kullanılabilir. Avantajlar zaman adımları üzerinden standartlaştırılır.
PPO olasılık oranı her ajan için ayrı hesaplanır.

Başlangıç ayarları Adam için 0,0003 öğrenme oranı, γ = 0,99, λ = 0,95,
PPO kırpma sınırı 0,2 ve entropi katsayısı 0,01 olarak seçildi.
Her güncellemede veri 4 kez işlenir. Grup boyutu en fazla 32 zaman adımıdır.
İskonto karar başınadır. Son 20 saniyelik aralık tek bir son adım sayılır.

`python -B -m unittest -v mappo.tests.test_mappo` yalnızca algoritmayı sınar.
`python -B -m unittest -v mappo.tests.test_mappo_sumo` ise normal senaryosunda
seed 101 ile 11 adım toplar ve bir güncelleme yapar. Model diske yazılmaz.
Gözlem ve ödül ölçeklerinin eğitim verisine göre ayarlanması Aşama 3'e aittir.

## Ortamı sabit eylemlerle kullanma


```python
from mappo.environment import TrafficEnvironment

env = TrafficEnvironment()
try:
    local, state, info = env.reset("normal", 42)
    done = False
    while not done:
        local, state, reward, done, info = env.step([0, 1, 2])
        print(info["end_s"], reward, info["applied"])
finally:
    env.close()
```

Her süreçte tek TraCI oturumu kullanılır. Rotalar geçici dizinde üretilir.
Ajan sırası signal_plans.json içindeki sıradır.

| Ajan | SUMO kimliği |
|---|---|
| A | cluster_14337420202_261369056 |
| B | joinedS_14337420223_cluster_14337420234_261369058 |
| C | cluster_14337420261_261397253 |

Eylemler 0 fixed, 1 favor_x, 2 favor_y. Yerel gözlem boyutu 3 × 8,
ortak durum sırayla birleştirilmiş 24 sayıdır. Her satırda sırasıyla
X kuyruğu (araç), Y kuyruğu (araç), araç sayısı, anlık toplam bekleme (s),
araç sayısıyla ağırlıklandırılmış hız (m/s), doluluk (%), plan kodu ve
çevrimde geçen süre (s) bulunur. İlk altı değer son tam 5 saniyelik
pencereden hesaplanır. Şerit grupları spark_streaming/lane_groups.json dosyasındadır.

İlk 80 saniye fixed ile geçer. İlk karar 71–75. saniyelerin gözlemine dayanır.
Karar girdisi olarak yalnızca local veya state kullanılır. info tanılama içindir.
Plan, 80. saniyenin ölçümünden sonra ve 81. adım başlamadan uygulanır.
İlk ödül 81–160 aralığını kapsar. Son eylem 881–900 aralığında 20 saniye
etkilidir. Bitiş gözlemi 896–900 aralığını kullanır. Toplam 11 karar vardır.

İlk modelin ortak ödülü `-a * Q - b * W + c * F` şeklindedir. Q kavşak ve saniye başına
ortalama duran araç sayısı, W izlenen şeritlerdeki duruşların araç-saniye
toplamı, F ağda tamamlanan yolculuk sayısıdır. Her saniye duran araçlar
birer kez sayılır. Q ve W aynı ölçümden gelir ve sabit uzunlukta orantılıdır.
Varsayılan ağırlıklar (1, 1, 1) ortam testi içindir. Eğitimden önce ölçekler
ve ağırlıklar eğitim verisiyle belirlenmelidir.

Entegrasyon testi normal senaryosunda seed 42 ile 2.700 ölçümü producer
ile karşılaştırır. Dönüşümlü planlarla iki koşunun rotalarını ve ölçümlerini
denetler. 42, 43 ve 44 eğitim için ayrılmamıştır, karşılaştırmada kullanılır.

## Canlı kullanım

300 eğitim koşusundan doğrulamayla seçilen 75. güncelleme kullanılır.
11 gözlem ve üçlü kavşak kimliği Actor'a girer. Spark 71–75 aralığını
toplar. Seçilen program 80. saniye ölçümünün ardından uygulanır.
Sonraki kararlar 80 saniye arayla alınır. Kafka testi ve başlatma
komutları [ana dizinde](../README.md) bulunuyor.

Ağırlıkları eğitim ortamında yeniden aktarmak için proje kökünde
`python -m mappo.export_actor mappo/runs/identity_300/update_0075.pt`
çalıştırın. Başka model kullanırsanız yeni JSON dosyasının SHA-256
değerini kontrol edip `.env` içinde ACTOR_SHA256 olarak tanımlayın.
Canlı servis yalnızca JSON dosyasını okur.
