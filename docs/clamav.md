# ClamAV denetim motoru

OCIP referans sunucusunun `clamav` politikası, yerel Unix soketi üzerinden çalışan bir `clamd` servisine `INSTREAM` ile HTTP gövdesinin baytlarını gönderir. Tam tarama sonucunda `OK` izin, `FOUND` blok üretir. Geçersiz yanıt, motor hatası ve zaman aşımı denetim hatasına dönüşür. Trafiği karşılayan ağ geçidi bu sonucu uygular. [ClamAV INSTREAM sözleşmesi](https://docs.clamav.net/manual/Usage/ClamdProtocol.html#instream)

## Etkinleştirme

Referans sunucuya çalışan `clamd` soketini ver ve ağ geçidi adaptöründe istek ve yanıt politikası olarak `clamav` seç. Sokete referans sunucu sürecinin erişebilmesi gerekir. Mevcut demo mTLS kaydı bu politikayı tenant A’ya her iki yön için verir.

ClamAV etkin referans sunucu, bir kiracı için en fazla 24, sunucu genelinde 48 denetim oturumu açar ve aynı anda en fazla 24 denetim işçisi çalıştırır. Bir ağ geçidi, gRPC bağlantısında en fazla 32 eşzamanlı akış açabilir. Çıkış parçaları en fazla 64 KiB ve istemcinin müzakere ettiği çıkış kredisiyle sınırlıdır. Ağ geçidi özgün ham dosyayı sakladığında giriş parçası 256 KiB’a kadar çıkabilir.

```sh
ocip-server 127.0.0.1:5443 /path/to/server-tls --clamd-socket /run/clamav/clamd.ctl
ocip-icap 127.0.0.1:1344 https://127.0.0.1:5443 localhost /path/to/client-tls clamav clamav
```

Politika, desteklenen `identity` kodlamalı buffered gövdeleri ve 16 MiB’a kadar akışlı ham dosya ve multipart gövdelerini kapsar. Ham dosya yükleme ve indirmelerinde `clamd` dosyanın özgün baytlarını alır. Multipart için `clamd` tüm MIME gövdesini alır, yerel ayrıştırıcı form yapısını ayrıca doğrular. Ağ geçidi adaptörü çıktı parçalarını son karar ve başarılı gRPC kapanışı gelene kadar geçici dosyada tutar. `clamd` tarafında `StreamMaxLength`, `MaxFileSize`, `MaxScanSize` ve limit aşımı davranışını bu bütçeye göre ayarla. Pilot, limit aşımının tespit olarak bildirilmesini sağlayan `AlertExceedsMax yes` kullanır. [OCIP profilleri](protocol.md#mod-ve-içerik-desteği) · [ClamAV soket ve boyut ayarları](https://docs.clamav.net/manual/Usage/ClamdProtocol.html)

## Gerçek ICAP karşılaştırması

Docker pilotu Squid, c-icap `virus_scan`, OCIP referans sunucusu ve tek bir `clamd` süreci çalıştırır. Yerel bir test imzası, küçük ve 1 MiB üzerindeki ham dosyalarda, DEFLATE sıkıştırmalı ZIP üyesinde ve 1 MiB üzerindeki multipart dosya parçasında denetim eşleşmesi üretir. Her iki ağ geçidi yolu aynı soketi, imza veritabanını ve tarama limitlerini kullanır. c-icap’te `SendPercentData 0`, `PassOnError off` ve Squid’de `bypass=off` kullanılır. [c-icap tarama yapılandırması](https://c-icap.sourceforge.net/c-icap-modules.conf-0.5.x.html)

```sh
docker build -f examples/clamav/Dockerfile -t ocip-clamav-parity:local .
docker run --rm --network none ocip-clamav-parity:local
```

Karşılaştırma izin durumunda tüm özgün baytların korunmasını, blok durumunda HTTP sonucunu ve özgün gövdenin iletilmemesini ölçer. Ayrıca `clamd` durdurularak hata politikası görünür hale getirilir. Pilotun kapsamı zararsız test imzası ve test edilen aktarım kararlarıyla sınırlıdır.

Squid 6.13, c-icap 0.5.10 ve ClamAV 1.4.6 ile sıkıştırılmamış profiller için `REQMOD` ve `RESPMOD` yönlerinde toplam 20 ölçüm yapıldı. Ham dosya streaming vakalarında gövde yaklaşık 1,25 MiB’dı ve test imzası dosyanın sonundaki baytlardaydı.

| Senaryo | ICAP | OCIP |
| --- | --- | --- |
| Temiz küçük ham dosya, ZIP ve 1,25 MiB ham dosya veya multipart | `201`, gövde bayt bayt aynı | `201`, gövde bayt bayt aynı |
| İmza eşleşen küçük ham dosya ve ZIP | `403`, özgün gövde iletilmedi | `403`, özgün gövde iletilmedi |
| İmza eşleşen 1,25 MiB ham dosya veya multipart | Her iki yönde HTTP zaman aşımı, özgün gövde iletilmedi | Her iki yönde `403`, özgün gövde iletilmedi |
| Tarama motoru durduruldu, küçük dosya | `500`, özgün gövde iletilmedi | `500`, özgün gövde iletilmedi |
| Tarama motoru durduruldu, 1,25 MiB ham dosya | `REQMOD` için `500`. `RESPMOD` için `201` başlığından sonra eksik yanıt, 0 gövde baytı. | Her iki yönde `500`, özgün gövde iletilmedi |

ClamAV kayıtları, tarayıcının her iki yol ve yönde beklenen kararı verdiğini doğruladı. Büyük tespitli yüklemelerde doğrudan c-icap yanıtı `req-hdr` ve `req-body` bölümlerini bildirdi. Squid bu yüklemelerde ve motor kesintisindeki büyük yüklemede origin’e bir istek başlığı gönderdi ve özgün gövdeden 0 bayt aktardı. OCIP yolunda origin’e istek açılmadı. Tespitli `RESPMOD` vakalarında Squid zaman aşımına kadar istemciye 0 yanıt gövdesi baytı iletti.

### Gzip ve Brotli sonuçları

Aynı `clamd` süreciyle 16 ek senaryo karşılaştırıldı. Temiz ve imzalı ham dosyalar açıldığında yaklaşık 1,25 MiB’dı. Kesilmiş akışlar ve açıldığında 16 MiB’ı aşan gövdeler iki yönde de denendi.

| Senaryo | Squid + c-icap | Squid + OCIP köprüsü |
| --- | --- | --- |
| Temiz `gzip` ve `br` | İki yönde `201`, sıkıştırılmış baytlar aynı | İki yönde `201`, sıkıştırılmış baytlar aynı |
| İmza eşleşen `gzip` | İki yönde `403` | İki yönde `403` |
| İmza eşleşen `br` | `REQMOD` için `201`, özgün gövde iletildi ve motor `OK` kaydetti. `RESPMOD` için `403`. | İki yönde motor `FOUND` kaydetti ve `403` döndü. |
| Kesilmiş `gzip` / `br` | Kesilmiş gzip iki yönde ve kesilmiş Brotli yüklemede `201` ile geçti. Kesilmiş Brotli indirmede `403`. | İki yönde tarama öncesinde reddedildi. |
| Açıldığında 16 MiB sınırını aşan `gzip` / `br` | Gzip iki yönde tamamlanmadı. Brotli yüklemede `201`, indirmede `403`. | İki yönde tarama öncesinde reddedildi. |

OCIP köprüsü bozuk kodlama için ICAP `400`, açılmış boyut sınırı için ICAP `413` verir. Pilotun Squid ağ geçidi bu ICAP hatalarını HTTP `500` olarak yansıttı. Envoy pilotunun tamponlu rotasında karşılık gelen HTTP sonuçları `400` ve `413` olarak doğrulandı.

## Eşzamanlı yük testi

```sh
docker build -f examples/clamav/Dockerfile -t ocip-clamav-benchmark:local .
docker run --rm --network none --cpus 4 --memory 2g \
  ocip-clamav-benchmark:local python3 examples/clamav/benchmark.py
```

Her fazda tek Squid ağ geçidi yüklemeleri `REQMOD`, indirmeleri `RESPMOD` ile taratır. İşçilerin yarısı POST yüklemesi, yarısı GET indirmesi yapar. Aynı temiz dosyalar, tek `clamd` süreci ve aynı politika iki yolda da kullanılır. ClamAV önbelleği kapalıdır. Her fazdan önce her iki yönde bir test imzası bloklanır. Başarılı gövdeler SHA-256 ile doğrulanır ve faz başına ClamAV tarama sayısı kontrol edilir.

Varsayılan çalışma 256 KiB ve 2 MiB dosyaları 2, 8 ve 16 eşzamanlı işçiyle test eder. Her koşul dört saniyelik iki ölçüm fazında yinelenir ve ICAP ile OCIP’in çalışma sırası ters çevrilir. Başarılı işlem gecikmesi istemci tarafından gövde tamamlanana kadar ölçülür. Aktarım hızı yalnızca doğrulanmış dosya baytlarını içerir. CPU, bir mantıksal çekirdeğin yüzdesi olarak Squid, uyarlama servisleri ve ClamAV süreçlerinin toplamıdır. Tepe bellek, bu süreçlerin 100 ms aralıklı RSS toplamının en yüksek değeridir ve ortak sayfaları birden fazla sayabilir. Sürücü ile origin kaynak ölçümüne dahil edilmez. Çıktının `BENCHMARK_JSON` satırı faz sonuçlarını ve gecikme örneklerini içerir. [Squid uyarlama kuralları](https://www.squid-cache.org/Doc/config/adaptation_access/)

### İlk ölçüm

Bu koşu Docker Desktop ARM64 üzerinde 4 vCPU ve 2 GiB bütçeyle yapıldı. Aşağıdaki p95 değerleri başarılı işlemlerden, aktarım hızları ise iki tekrarın başarılı dosya baytları ve toplam süresinden hesaplandı. Az örnekli p95 değerleri karşılaştırmaya alınmadı.

| Gövde | İşçi | Yol | Başarılı / deneme | Toplam MiB/s | Yükleme / indirme p95 (ms) | CPU (% tek çekirdek) | Tepe RSS (MiB) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 256 KiB | 2 | ICAP | 6142 / 6142 | 191,87 | 2,7 / 3,0 | 204,4 | 201,7 |
| 256 KiB | 2 | OCIP | 781 / 781 | 24,07 | 47,0 / 47,6 | 75,7 | 196,6 |
| 256 KiB | 8 | ICAP | 8061 / 8061 | 251,49 | 41,6 / 43,0 | 330,6 | 207,1 |
| 256 KiB | 8 | OCIP | 14 / 59546 | 0,44 | — / — | 41,4 | 200,7 |
| 256 KiB | 16 | ICAP | 7040 / 7040 | 218,49 | 56,2 / 58,9 | 310,8 | 211,5 |
| 256 KiB | 16 | OCIP | 10 / 67876 | 0,29 | — / — | 35,9 | 203,7 |
| 2 MiB | 2 | ICAP | 920 / 920 | 229,22 | 17,3 / 20,2 | 215,9 | 207,6 |
| 2 MiB | 2 | OCIP | 74 / 74 | 18,12 | 284,7 / 290,0 | 170,1 | 207,1 |
| 2 MiB | 8 | ICAP | 1210 / 1210 | 299,76 | 120,9 / 85,9 | 321,3 | 222,3 |
| 2 MiB | 8 | OCIP | 4 / 12058 | 1,00 | — / — | 23,4 | 203,5 |
| 2 MiB | 16 | ICAP | 1102 / 1102 | 271,17 | 163,9 / 200,3 | 321,6 | 229,3 |
| 2 MiB | 16 | OCIP | 4 / 13984 | 0,90 | — / — | 24,8 | 204,4 |

Sekiz işçide OCIP köprüsü `ResourceExhausted/TenantQuota` kaydetti ve Squid hem `REQMOD` hem `RESPMOD` servisini art arda hatalardan sonra askıya aldı. Denemeler kapalı döngüde gecikmesiz sürdüğü için hızlı retler toplam deneme sayısını artırdı. [Squid hizmet hata eşiği](https://www.squid-cache.org/Doc/config/icap_service_failure_limit/)

İki işçide hiç hata yokken başarılı GiB başına toplam CPU süresi 256 KiB dosyada ICAP için 10,9, OCIP için 32,2 saniyeydi. 2 MiB dosyada sırasıyla 9,6 ve 96,1 saniyeydi.

`--seconds 3 --concurrency 8 --keep-service-active` ile ikinci bir tanı koşusu yapıldı. Bu koşuda yalnızca Squid’in askıya alma eşiği kapatıldı ve `bypass=off` korundu. OCIP 256 KiB dosyada 1.804 denemenin 281’ini (11,41 MiB/s), 2 MiB dosyada 2.171 denemenin dördünü (1,24 MiB/s) tamamladı. ICAP sırasıyla 251,97 ve 310,19 MiB/s ölçtü ve tüm denemeleri tamamladı. Her iki boyutta da OCIP köprüsü ağırlıklı olarak kiracı kotası hataları kaydetti.

### Kota ve akış iyileştirmesinden sonraki ölçüm

Aynı ARM64 Docker Desktop ortamında 4 vCPU ve 2 GiB bütçeyle varsayılan komut yeniden çalıştırıldı. ClamAV politika, imza ve tarama ayarları ile Squid’in varsayılan hata eşiği korundu. İki tekrarın başarılı işlem örnekleri birleştirildi. CPU ve RSS, Squid, uyarlama servisleri ve ClamAV süreçlerinin toplamıdır.

| Gövde | İşçi | Yol | Başarılı / deneme | MiB/s | Yükleme / indirme p95 (ms) | CPU (% tek çekirdek) | Tepe RSS (MiB) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 256 KiB | 2 | ICAP | 6008 / 6008 | 187,68 | 2,9 / 3,3 | 205,0 | 201,6 |
| 256 KiB | 2 | OCIP | 5162 / 5162 | 161,21 | 3,9 / 3,9 | 203,1 | 198,5 |
| 256 KiB | 8 | ICAP | 8090 / 8090 | 252,65 | 41,6 / 43,1 | 333,0 | 206,7 |
| 256 KiB | 8 | OCIP | 6965 / 6965 | 217,45 | 44,7 / 44,4 | 346,3 | 212,8 |
| 256 KiB | 16 | ICAP | 6929 / 6929 | 215,92 | 55,2 / 58,1 | 309,3 | 213,1 |
| 256 KiB | 16 | OCIP | 6109 / 6109 | 190,57 | 64,5 / 63,1 | 330,4 | 224,9 |
| 2 MiB | 2 | ICAP | 908 / 908 | 226,07 | 17,7 / 20,6 | 215,6 | 207,0 |
| 2 MiB | 2 | OCIP | 728 / 728 | 181,42 | 22,8 / 25,9 | 252,4 | 222,0 |
| 2 MiB | 8 | ICAP | 1247 / 1247 | 310,46 | 75,9 / 92,2 | 344,8 | 222,7 |
| 2 MiB | 8 | OCIP | 840 / 840 | 207,41 | 95,2 / 105,0 | 361,6 | 240,7 |
| 2 MiB | 16 | ICAP | 1092 / 1092 | 271,68 | 152,2 / 204,1 | 319,0 | 231,6 |
| 2 MiB | 16 | OCIP | 822 / 822 | 200,74 | 192,8 / 224,0 | 357,8 | 246,9 |

OCIP tekrar koşusunda doğrulanan 20.626 işlemin tamamını bitirdi. Köprü kiracı kotası reddi kaydetmedi ve Squid denetim hizmetini askıya almadı. Dosyalar son ClamAV kararı ve başarılı gRPC kapanışından sonra iletildi.

İki işçili 2 MiB senaryosunda OCIP’in doğrulanmış aktarım hızı 18,12 MiB/s’den 181,42 MiB/s’ye çıktı. Yükleme p95 değeri 284,7 ms’den 22,8 ms’ye, indirme p95 değeri 290,0 ms’den 25,9 ms’ye düştü.

### Ham dosya akışının faz profili

`OCIP_PROFILE=1` ile çalışan köprü denetim süresini, ICAP yanıt süresini ve gRPC üzerinden dönen gövde baytlarını kaydeder. OCIP sunucusu ClamAV soketine yazma süresini ve son bloktan sonra karar bekleyişini kaydeder. Köprünün denetim süresi, ClamAV karar bekleyişiyle örtüşür. Aşağıdaki kısa profil koşuları 2 MiB gövdelerle yapıldı. Tam yük testi profil günlükleri kapalıyken çalıştırıldı.

| İşçi | Köprü denetim medyanı, önce → sonra | ClamAV karar medyanı, önce → sonra | Uyarlama CPU, önce → sonra | OCIP dönüş gövdesi |
| ---: | ---: | ---: | ---: | ---: |
| 2 | 19,0 → 16,0 ms | 13,6 → 13,5 ms | 0,90 → 0,76 çekirdek | 2 MiB → 0 |
| 8 | 45,3 → 62,7 ms | 14,9 → 16,6 ms | 1,52 → 1,16 çekirdek | 2 MiB → 0 |

Kısa profilde sekiz işçide uyarlama CPU’su azalırken denetim medyanı arttı. Tam yük testi, iki tekrar ve her iki dosya boyutuyla uçtan uca sonuçları ölçer.

```sh
docker run --rm --network none --cpus 4 --memory 2g -e OCIP_PROFILE=1 \
  ocip-clamav-benchmark:local python3 examples/clamav/benchmark.py \
  --seconds 2 --repeats 1 --concurrency 2 8 --size-kib 2048
```

### Geri dönüş gövdesi kaldırıldıktan sonraki ölçüm

Aynı ClamAV ve politikayla iki tekrar yapıldı. CPU ve tepe RSS, Squid, uyarlama servisi ve ClamAV süreçlerinin toplamıdır.

| Gövde | İşçi | Yol | Başarılı / deneme | MiB/s | Yükleme / indirme p95 (ms) | CPU (% tek çekirdek) | Tepe RSS (MiB) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 256 KiB | 2 | ICAP | 6119 / 6119 | 191,14 | 2,7 / 3,1 | 204,8 | 201,4 |
| 256 KiB | 2 | OCIP | 5180 / 5180 | 161,79 | 3,6 / 3,7 | 204,3 | 198,6 |
| 256 KiB | 8 | ICAP | 8004 / 8005 | 249,91 | 41,6 / 43,4 | 330,3 | 206,6 |
| 256 KiB | 8 | OCIP | 6941 / 6941 | 215,81 | 44,7 / 44,0 | 342,6 | 215,7 |
| 256 KiB | 16 | ICAP | 6800 / 6800 | 211,98 | 56,0 / 59,2 | 306,6 | 211,2 |
| 256 KiB | 16 | OCIP | 5971 / 5971 | 186,30 | 64,8 / 63,7 | 329,1 | 223,4 |
| 2 MiB | 2 | ICAP | 908 / 908 | 226,36 | 17,4 / 20,5 | 215,8 | 207,0 |
| 2 MiB | 2 | OCIP | 853 / 853 | 212,52 | 19,2 / 22,2 | 261,8 | 216,9 |
| 2 MiB | 8 | ICAP | 1243 / 1243 | 307,42 | 75,1 / 90,7 | 341,4 | 222,9 |
| 2 MiB | 8 | OCIP | 927 / 927 | 229,03 | 90,6 / 106,3 | 355,2 | 234,9 |
| 2 MiB | 16 | ICAP | 1087 / 1087 | 269,73 | 143,6 / 204,6 | 318,2 | 230,5 |
| 2 MiB | 16 | OCIP | 904 / 904 | 222,48 | 191,3 / 234,8 | 347,4 | 250,6 |

2 MiB dosyalarda OCIP’in önceki tam koşuya göre aktarım hızı aşağıda verilmiştir.

- 2 işçi: 181,42 → 212,52 MiB/s.
- 8 işçi: 207,41 → 229,03 MiB/s.
- 16 işçi: 200,74 → 222,48 MiB/s.

### Linux aktarım iyileştirmesinden sonraki ölçüm

ICAP köprüsü izin verilen geçici dosyayı Linux üzerinde `sendfile` ile iletti. OCIP sunucusu tamponlu ham dosyayı ClamAV dışında ikinci kez biriktirmedi. İşçi aşaması gerektirmeyen ham dosya akışında kümülatif giriş kredileri iki parçada bir gönderildi. ClamAV INSTREAM parça başlığı ve verisi tek vektörlü yazımda gönderildi.

Ölçüm aynı Squid, aynı ClamAV ve politika ile 4 vCPU ve 2 GiB Docker bütçesinde yapıldı. Sütunlardaki CPU ve bellek değerleri Squid, uyarlama ve ClamAV süreçlerinin toplamıdır.

| Gövde | İşçi | Yol | Başarılı / deneme | MiB/s | Yükleme / indirme p95 (ms) | CPU (% tek çekirdek) | Tepe RSS (MiB) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 256 KiB | 2 | ICAP | 6076 / 6076 | 189,76 | 2,8 / 3,2 | 204,6 | 201,6 |
| 256 KiB | 2 | OCIP | 5305 / 5305 | 165,72 | 3,4 / 3,5 | 200,7 | 197,8 |
| 256 KiB | 8 | ICAP | 8055 / 8055 | 250,14 | 39,7 / 42,5 | 331,3 | 206,8 |
| 256 KiB | 8 | OCIP | 7051 / 7051 | 220,15 | 43,7 / 43,2 | 343,6 | 211,8 |
| 256 KiB | 16 | ICAP | 6898 / 6898 | 204,84 | 58,1 / 59,8 | 293,9 | 211,3 |
| 256 KiB | 16 | OCIP | 6321 / 6321 | 195,60 | 66,7 / 65,0 | 329,5 | 223,5 |
| 2 MiB | 2 | ICAP | 908 / 908 | 226,07 | 17,5 / 20,5 | 215,7 | 207,1 |
| 2 MiB | 2 | OCIP | 819 / 819 | 203,56 | 21,7 / 25,1 | 248,9 | 216,6 |
| 2 MiB | 8 | ICAP | 1238 / 1238 | 307,20 | 74,4 / 91,4 | 343,8 | 222,9 |
| 2 MiB | 8 | OCIP | 1009 / 1009 | 249,99 | 86,4 / 102,6 | 355,8 | 239,6 |
| 2 MiB | 16 | ICAP | 1066 / 1066 | 262,57 | 150,5 / 217,9 | 321,1 | 233,8 |
| 2 MiB | 16 | OCIP | 936 / 936 | 228,31 | 185,7 / 226,6 | 341,7 | 248,6 |

2 MiB dosyaların önceki ve güncel OCIP aktarım hızları.

- 2 işçi, 212,52 → 203,56 MiB/s.
- 8 işçi, 229,03 → 249,99 MiB/s.
- 16 işçi, 222,48 → 228,31 MiB/s.

## Envoy ile köprüsüz karşılaştırma

```sh
docker build --target envoy-benchmark -f examples/clamav/Dockerfile -t ocip-envoy-benchmark:local .
docker run --rm --network none --cpus 4 --memory 2g ocip-envoy-benchmark:local
```

Profil iki zinciri sırayla çalıştırır. ICAP tarafında Squid, c-icap üzerinden ClamAV’a ulaşır. OCIP tarafında Envoy `ext_proc` filtresi, `ocip-envoy --file-streaming` adaptörünü çağırır. Adaptör, referans OCIP sunucusuyla gRPC ve mTLS üzerinden konuşur. ICAP köprüsü bu profilde başlatılmaz. Envoy, yükleme rotasında istek gövdesini, indirme rotasında yanıt gövdesini `FULL_DUPLEX_STREAMED` ile taratır. Her iki dosya boyutunda da aynı Envoy akış modu kullanılır. [Envoy akış modları](https://www.envoyproxy.io/docs/envoy/v1.40.2/api-v3/extensions/filters/http/ext_proc/v3/processing_mode.proto)

İki zincir aynı Docker konteynerinde aynı `clamd` sürecini, imzayı ve tarama limitlerini kullanır. ClamAV önbelleği kapalıdır. Her faz öncesi imzalı yükleme ve indirme vakalarıyla blok politikası doğrulanır. Ham dosya onaylanana kadar Envoy adaptöründe özgün baytlar saklanır. Başarılı işlemler SHA-256 ile denetlenir. Envoy bir ağ geçidi işçisiyle çalışır. Yük işçileri 2, 8 ve 16 olarak değiştirilir. Bu ölçüm iki tam ağ geçidi zincirini kapsar.

### Linux’ta ClamAV’a dosya tanıtıcısıyla aktarım

`ocip-server ... --clamd-socket /path/to/clamd.sock --clamd-file-descriptor` açıkken sunucu, özgün baytları ağ geçidinde saklanan ham dosyayı Linux’ta anonim bir dosyaya yazar. `ContentEnd` sonrasında aynı yerel ClamAV sürecine `FILDES` ile dosya tanıtıcısını aktarır. Böylece ClamAV soketi gövde baytlarını ikinci kez taşımaz. Yöntem, yerel Unix soketinde `FILDES` destekleyen bir ClamAV ve OCIP gövde sınırıyla uyumlu ClamAV `MaxFileSize` ayarı gerektirir. Karşılaştırmada `StreamMaxLength` ile `MaxFileSize` aynı 16 MiB değerindedir.

Her dosya OCIP’in ham akış sınırına tabidir. Aynı anda en fazla 16 dosya tanıtıcısı için sunucuda hazırlama yapılır. Bu sınır dolduğunda veya anonim dosya oluşturulamadığında yeni akış `INSTREAM` kullanır. Diğer içerik profilleri de `INSTREAM` kullanır. Dosya tesliminden sonra hata veya eksik motor cevabı işlemi durdurur. Envoy, başarı kararı ve gRPC oturumu tamamlanıncaya kadar özgün HTTP gövdesini tutar.

```sh
docker run --rm --network none --cpus 4 --memory 2g ocip-envoy-benchmark:local \
  python3 examples/clamav/benchmark.py --envoy --clamd-file-descriptor
```

### Envoy ve Squid ölçümleri

Envoy 1.40.2, Squid 6.13, c-icap 0.5.10 ve ClamAV 1.4.6 kullanıldı. Docker bütçesi 4 vCPU ve 2 GiB’dı. Her koşul iki kez, dört saniye boyunca ölçüldü. CPU ve RSS değerleri ağ geçidi, uyarlama servisi ve ClamAV süreçlerinin toplamıdır.

| Gövde | İşçi | Yol | Başarılı / deneme | MiB/s | Yükleme / indirme p95 (ms) | CPU (% tek çekirdek) | Tepe RSS (MiB) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 256 KiB | 2 | Squid + c-icap | 6174 / 6174 | 192,90 | 2,7 / 3,0 | 204,7 | 201,5 |
| 256 KiB | 2 | Envoy + OCIP | 5050 / 5050 | 157,72 | 3,5 / 3,5 | 222,4 | 104,2 |
| 256 KiB | 8 | Squid + c-icap | 8050 / 8050 | 250,06 | 41,5 / 43,5 | 330,0 | 206,6 |
| 256 KiB | 8 | Envoy + OCIP | 6478 / 6478 | 200,57 | 50,9 / 51,1 | 364,5 | 117,5 |
| 256 KiB | 16 | Squid + c-icap | 6963 / 6963 | 215,98 | 55,0 / 57,5 | 307,9 | 212,5 |
| 256 KiB | 16 | Envoy + OCIP | 6015 / 6015 | 186,34 | 67,5 / 67,3 | 354,4 | 135,4 |
| 2 MiB | 2 | Squid + c-icap | 906 / 906 | 226,07 | 17,3 / 20,5 | 216,0 | 207,5 |
| 2 MiB | 2 | Envoy + OCIP | 848 / 848 | 211,30 | 20,1 / 20,6 | 250,2 | 156,5 |
| 2 MiB | 8 | Squid + c-icap | 1241 / 1241 | 308,21 | 79,0 / 95,6 | 344,1 | 222,8 |
| 2 MiB | 8 | Envoy + OCIP | 1029 / 1029 | 255,09 | 93,4 / 93,5 | 370,2 | 204,7 |
| 2 MiB | 16 | Squid + c-icap | 1080 / 1080 | 265,90 | 152,8 / 209,3 | 317,9 | 227,0 |
| 2 MiB | 16 | Envoy + OCIP | 1051 / 1051 | 256,01 | 182,3 / 183,4 | 369,4 | 258,7 |

Squid + c-icap 24.414, Envoy + OCIP 20.471 ölçülen işlemin tamamını bitirdi. Envoy profilinde ayrı bir geç doğrulama çalıştırıldı. 2 MiB dosyanın sonundaki imza hem yüklemede hem indirmede HTTP `403` ve boş yanıt gövdesi üretti. Engellenen yükleme origin’e ulaşmadı.

### Envoy adaptörünün sekiz işçili faz profili

Kısa profil koşularında `OCIP_PROFILE=1` ile OCIP kararı gelene kadarki süre, Envoy’a oynatma süresi ve saklama ortamı ölçüldü. ClamAV bekleme süresi karar aşamasıyla örtüşebilir. CPU örnekleri Envoy, adaptör, OCIP sunucusu ve ClamAV için ayrı toplandı. Tam karşılaştırmada profil günlükleri kapalıdır.

| Gövde | Envoy adaptörü CPU, önce → sonra | Karara kadar medyan | Envoy’a oynatma medyanı | Özgün gövde saklama |
| --- | ---: | ---: | ---: | --- |
| 256 KiB | 0,88 → 0,62 çekirdek | 3,92 → 3,89 ms | 0,30 → 0,03 ms | Disk → bellek |
| 2 MiB | 0,80 → 0,58 çekirdek | 72,57 → 28,16 ms | 2,40 → 1,96 ms | Disk → bellek |

2 MiB kısa profilde Envoy + OCIP toplamda yaklaşık 3,70 → 3,73 çekirdek kullanırken 253,44 → 282,89 MiB/s aktardı. Başarılı GiB başına CPU süresi 15,0 → 13,5 saniye oldu.

### Envoy akışı iyileştirildikten sonraki ölçüm

Tam karşılaştırma aynı ClamAV politikasıyla 4 vCPU ve 2 GiB Docker bütçesinde, 2, 8 ve 16 işçide dosya boyutu başına iki tekrarla yapıldı. CPU ve RSS ağ geçidi, uyarlama katmanı ve ClamAV süreçlerini kapsar.

| Gövde | İşçi | Yol | Başarılı / deneme | MiB/s | Yükleme / indirme p95 (ms) | CPU (% tek çekirdek) | Tepe RSS (MiB) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 256 KiB | 2 | Squid + c-icap | 6216 / 6217 | 194,16 | 2,7 / 3,0 | 205,2 | 201,4 |
| 256 KiB | 2 | Envoy + OCIP | 5293 / 5293 | 165,31 | 3,3 / 3,3 | 206,4 | 104,7 |
| 256 KiB | 8 | Squid + c-icap | 8003 / 8005 | 249,69 | 40,6 / 42,7 | 329,2 | 206,7 |
| 256 KiB | 8 | Envoy + OCIP | 7393 / 7393 | 230,84 | 44,3 / 44,6 | 362,2 | 120,5 |
| 256 KiB | 16 | Squid + c-icap | 6918 / 6918 | 215,56 | 59,3 / 60,6 | 306,7 | 211,3 |
| 256 KiB | 16 | Envoy + OCIP | 6583 / 6583 | 204,45 | 65,8 / 65,6 | 351,0 | 129,6 |
| 2 MiB | 2 | Squid + c-icap | 908 / 908 | 226,28 | 17,4 / 20,6 | 215,6 | 207,1 |
| 2 MiB | 2 | Envoy + OCIP | 853 / 853 | 212,82 | 20,2 / 20,5 | 224,2 | 165,5 |
| 2 MiB | 8 | Squid + c-icap | 1234 / 1234 | 307,02 | 77,6 / 95,0 | 343,3 | 223,1 |
| 2 MiB | 8 | Envoy + OCIP | 1132 / 1132 | 279,68 | 88,2 / 88,7 | 370,5 | 204,3 |
| 2 MiB | 16 | Squid + c-icap | 1084 / 1084 | 269,18 | 169,3 / 205,8 | 321,5 | 231,0 |
| 2 MiB | 16 | Envoy + OCIP | 1103 / 1103 | 271,27 | 177,0 / 179,6 | 367,6 | 280,0 |

Sekiz işçide önceki tam ölçüme göre Envoy + OCIP değişimi.

- 256 KiB, 200,57 → 230,84 MiB/s. Aktarılan GiB başına CPU süresi 18,6 → 16,1 saniye.
- 2 MiB, 255,09 → 279,68 MiB/s. Aktarılan GiB başına CPU süresi 14,9 → 13,6 saniye.

### OCIP sunucusu ve gRPC/mTLS profili

Sekiz işçili üç kısa koşuda önceki sürüm, yeni gRPC/HTTP/2 ayarlarıyla `INSTREAM` ve aynı ayarlarla `FILDES` ölçüldü. Gövdeyi saklayan ham dosya profili 128 KiB’a kadar Protobuf giriş parçası ve dört parçalık pencere müzakere ediyor. Rust SDK parçayı paylaşılabilir bayt tamponundan kuruyor. Sunucu da Protobuf alanını paylaşımlı tampon olarak alıyor. 64 KiB HTTP/2 çerçeveleri ve TCP vektörlü yazma mTLS bağlantısında etkin.

| 8 işçi | Gövde | Envoy + OCIP (MiB/s) | Sunucu CPU (% tek çekirdek) | Toplam CPU sn/GiB |
| --- | --- | ---: | ---: | ---: |
| Önceki sürüm | 256 KiB | 227,49 | 42,1 | 16,40 |
| gRPC/HTTP/2 + INSTREAM | 256 KiB | 243,06 | 36,3 | 15,43 |
| gRPC/HTTP/2 + FILDES | 256 KiB | 251,01 | 44,0 | 14,71 |
| Önceki sürüm | 2 MiB | 269,81 | 40,0 | 14,16 |
| gRPC/HTTP/2 + INSTREAM | 2 MiB | 298,95 | 30,4 | 12,70 |
| gRPC/HTTP/2 + FILDES | 2 MiB | 311,52 | 40,8 | 12,10 |

2 MiB’de medyan giriş parçası sayısı 33’ten 17’ye indi. Yeni gRPC ayarlarıyla `INSTREAM` yolunda ClamAV’a gövdeyi aktarma p95’i 55,0 ms, `FILDES` yolunda anonim dosyaya yazma p95’i 0,8 ms oldu. `FILDES` ile 2 MiB dosyada ClamAV’ın karar süresi medyanı 16,0 ms, OCIP sunucusunun gRPC girişini okuma süresi medyanı 4,1 ms idi. Giriş okuması, gRPC ve HTTP/2 işleme ile birlikte ağ ve çalışma zamanı beklemelerini içerir. CPU değerleri süreç düzeyindedir ve TLS işlemlerinin ayrı CPU payı ölçülmedi.

### gRPC ve FILDES iyileştirmelerinden sonraki ölçüm

Docker ARM64, 4 vCPU ve 2 GiB kullanıldı. Her koşul dört saniyelik iki fazda, ters sırayla tekrarlandı. İki yol da aynı ClamAV sürecini, tarama ayarlarını ve imzayı kullandı. Her fazda blok kararı, başarılı işlemlerde SHA-256 ve ClamAV tarama sayısı doğrulandı.

| Gövde | İşçi | Yol | Başarılı / deneme | MiB/s | Yükleme / indirme p95 (ms) | CPU (% tek çekirdek) | Tepe RSS (MiB) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 256 KiB | 2 | Squid + c-icap | 5937 / 5938 | 185,42 | 3,0 / 3,4 | 204,3 | 201,5 |
| 256 KiB | 2 | Envoy + OCIP | 5295 / 5295 | 165,37 | 3,7 / 3,7 | 193,9 | 106,7 |
| 256 KiB | 8 | Squid + c-icap | 7883 / 7884 | 245,24 | 42,1 / 44,0 | 328,6 | 206,7 |
| 256 KiB | 8 | Envoy + OCIP | 8248 / 8248 | 257,55 | 42,0 / 42,1 | 360,5 | 118,1 |
| 256 KiB | 16 | Squid + c-icap | 7043 / 7043 | 219,62 | 55,8 / 57,8 | 308,6 | 211,1 |
| 256 KiB | 16 | Envoy + OCIP | 7104 / 7104 | 221,75 | 64,7 / 64,9 | 342,1 | 131,8 |
| 2 MiB | 2 | Squid + c-icap | 897 / 897 | 223,72 | 18,9 / 21,2 | 216,0 | 207,1 |
| 2 MiB | 2 | Envoy + OCIP | 857 / 857 | 213,70 | 20,8 / 20,9 | 208,7 | 160,7 |
| 2 MiB | 8 | Squid + c-icap | 1247 / 1247 | 308,12 | 75,8 / 92,1 | 344,1 | 223,4 |
| 2 MiB | 8 | Envoy + OCIP | 1287 / 1287 | 318,45 | 80,9 / 81,5 | 369,2 | 222,0 |
| 2 MiB | 16 | Squid + c-icap | 1106 / 1106 | 274,68 | 146,5 / 201,0 | 321,4 | 231,1 |
| 2 MiB | 16 | Envoy + OCIP | 1224 / 1224 | 302,39 | 168,8 / 170,3 | 363,3 | 279,0 |

Sekiz işçide Envoy + OCIP, aynı koşudaki Squid + c-icap’a göre 256 KiB’de %5,0 ve 2 MiB’de %3,4 daha yüksek birleşik aktarım hızı verdi. Önceki tam OCIP ölçümüne göre GiB başına toplam CPU süresi sırasıyla 16,07 → 14,33 saniye (%10,8) ve 13,56 → 11,87 saniye (%12,5) düştü. Squid + c-icap aynı koşulda sırasıyla 13,72 ve 11,43 CPU sn/GiB kullandı.

Tepe RSS, anonim dosya sayfalarını kapsamaz. Konteynerin ayrı `shmem` tepe değeri OCIP’te 2 MiB dosyada 8 işçiyle 16,0 MiB, 16 işçiyle 22,8 MiB ölçüldü. ICAP fazlarında değer 0,03 MiB idi.

Ayrı sınır kontrolünde Envoy + OCIP, 16 MiB’lık temiz yükleme ve indirmeyi taradı ve dosya sonundaki test imzasını iki yönde de engelledi. 16 MiB’tan bir bayt büyük indirme HTTP 413 döndürdü. Squid + c-icap, test yapılandırmasında tam 16 MiB’lik 51 aktarımı tamamladı ve ClamAV günlüğünde bu aktarım gövdeleri için sıfır tarama kaydetti. Ölçüm aracı bu ek koşuyu durdurdu. Önceki Envoy adaptörü de yeni OCIP sunucusuyla 3 MiB yükleme ve indirme testini geçti.

### Envoy aktarımı ve tek iş parçacıklı çalışma zamanı

Bellekte tutulan ham dosyalar Envoy’a 256 KiB’a kadar parçalarla geri iletilir. Adaptör, Protobuf gövde alanlarını paylaşımlı bayt tamponları olarak alır ve geri iletim için bellekteki özgün gövdenin dilimlerini kullanır. OCIP sunucusu, özgün gövdeyi ağ geçidi sakladığında 256 KiB’a kadar giriş parçaları kabul eder. Gzip, Brotli, multipart ve diske taşan dosya yolları da desteklenir.

`ocip-envoy` dinleme adresi olarak TCP adresi veya `unix:/path/to/ext-proc.sock` kabul eder. Yerel soket, Envoy ve adaptörün erişebildiği özel bir çalışma dizininde tutulur. Adaptör ile OCIP sunucusu arasındaki bağlantı gRPC/mTLS kullanır. `OCIP_CURRENT_THREAD=1` adaptörde ve sunucuda Tokio’nun tek iş parçacıklı çalışma zamanını seçer. Her süreç kendi çalışma zamanını kullanır.

```sh
docker build --target envoy-benchmark -f examples/clamav/Dockerfile -t ocip-envoy-benchmark:local .
docker run --rm --network none --cpus 4 --memory 2g -e OCIP_CURRENT_THREAD=1 \
  ocip-envoy-benchmark:local python3 examples/clamav/benchmark.py \
  --envoy --envoy-adapter-unix --clamd-file-descriptor
```

Envoy 1.40.2, Squid 6.13, c-icap 0.5.10 ve ClamAV 1.4.6, ARM64 Docker’da 4 vCPU ve 2 GiB ile ölçüldü. Her koşul iki kez dörder saniye çalıştırıldı. İki yol aynı ClamAV sürecini, imzayı, önbellek ve limit ayarlarını kullandı. Her fazda iki yön için blok kararı, başarılı işlemlerde SHA-256 ve tarama sayısı doğrulandı.

| Gövde | İşçi | Yol | MiB/s | CPU sn/GiB | CPU (% tek çekirdek) | p95 yükleme / indirme (ms) | Tepe RSS (MiB) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 256 KiB | 2 | Squid + c-icap | 192,80 | 10,89 | 205,0 | 2,7 / 3,0 | 201,6 |
| 256 KiB | 2 | Envoy + OCIP | 183,13 | 10,71 | 191,5 | 3,0 / 3,0 | 101,0 |
| 256 KiB | 8 | Squid + c-icap | 250,33 | 13,47 | 329,3 | 40,3 / 43,1 | 207,3 |
| 256 KiB | 8 | Envoy + OCIP | 289,19 | 12,70 | 358,6 | 36,5 / 35,2 | 114,4 |
| 256 KiB | 16 | Squid + c-icap | 215,12 | 14,62 | 307,2 | 57,3 / 59,7 | 211,4 |
| 256 KiB | 16 | Envoy + OCIP | 252,57 | 14,04 | 346,3 | 63,4 / 61,5 | 124,4 |
| 2 MiB | 2 | Squid + c-icap | 227,46 | 9,71 | 215,6 | 17,2 / 20,4 | 207,2 |
| 2 MiB | 2 | Envoy + OCIP | 229,94 | 9,08 | 203,9 | 18,7 / 18,9 | 132,8 |
| 2 MiB | 8 | Squid + c-icap | 306,42 | 11,57 | 346,3 | 79,8 / 94,3 | 221,5 |
| 2 MiB | 8 | Envoy + OCIP | 359,51 | 10,55 | 370,3 | 77,6 / 78,3 | 169,8 |
| 2 MiB | 16 | Squid + c-icap | 268,67 | 12,16 | 319,0 | 154,4 / 207,6 | 226,9 |
| 2 MiB | 16 | Envoy + OCIP | 341,44 | 10,93 | 364,3 | 111,2 / 111,5 | 212,7 |

Envoy + OCIP, altı koşulda da GiB başına daha az CPU süresi kullandı. İki işçide 2 MiB’de %1,1 daha hızlı, 256 KiB’de %5,0 daha yavaştı. 256 KiB ve iki işçide önceki tam ölçümdeki 165,37 MiB/s, bu koşuda 183,13 MiB/s oldu. İki işçide adaptör ile OCIP sunucusunun toplam CPU kullanımı 256 KiB için %51,5 → %39,5, 2 MiB için %47,4 → %34,7 düştü. Uzunluk başlığını koruyan ayrı deneme ve iki Envoy işçisiyle yapılan deneme, kalan farkı kapatmadı.

### Küçük ham dosyada tek çağrı ve ClamAV bağlantısının yeniden kullanımı

Uzunluğu bilinen ve en fazla 256 KiB olan sıkıştırılmamış ham dosyalar için adaptör, özgün gövdeyi tutup mTLS üzerinden `InspectRetainedFile` çağrısı yapar. Standart akışın ayrı kabul, gövde ve bitiş mesajları bu dosyalar için tek istek ve tek karara iner. Envoy, doğrulanmış `ALLOW` gelene kadar gövdeyi iletmez.

Linux dosya tanıtıcısı seçeneği açıkken küçük dosya taramaları, yerel ClamAV `IDSESSION` bağlantısını ve anonim dosyayı yeniden kullanabilir. Bir bağlantıda aynı anda tek tarama yürür. Sunucu her kararın sıra numarasını doğrular ve yeni gövde daha kısaysa önceki dosyanın kalan baytlarını keser. En fazla 16 küçük dosya için ayrı hazırlama kapasitesi ayrılır. Bu kapasite dolduğunda `INSTREAM` kullanılır. [ClamAV protokolü](https://docs.clamav.net/manual/Usage/ClamdProtocol.html)

ARM64 Docker’da 4 vCPU ve 2 GiB ile her koşul ters sırada iki kez dörder saniye çalıştırıldı. İki yol ClamAV 1.4.6 sürecini ve tarama politikasını paylaştı. Önbellek kapalıydı. Her fazda iki yönlü blok kararı, başarılı gövdelerde SHA-256 ve ClamAV tarama sayısı doğrulandı.

| Gövde | İşçi | Yol | MiB/s | CPU sn/GiB | CPU (% tek çekirdek) | p95 yükleme / indirme (ms) | Tepe RSS (MiB) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 256 KiB | 2 | Squid + c-icap | 192,13 | 10,90 | 204,4 | 2,7 / 3,1 | 201,4 |
| 256 KiB | 2 | Envoy + OCIP | 194,63 | 9,97 | 189,4 | 2,8 / 2,8 | 99,0 |
| 256 KiB | 8 | Squid + c-icap | 245,99 | 13,71 | 329,4 | 41,2 / 43,2 | 207,1 |
| 256 KiB | 8 | Envoy + OCIP | 298,83 | 12,09 | 352,8 | 33,2 / 33,1 | 110,8 |
| 256 KiB | 16 | Squid + c-icap | 216,65 | 14,52 | 307,3 | 58,3 / 61,1 | 212,0 |
| 256 KiB | 16 | Envoy + OCIP | 262,12 | 13,50 | 345,7 | 62,3 / 60,9 | 119,6 |
| 2 MiB | 2 | Squid + c-icap | 227,26 | 9,73 | 216,0 | 17,1 / 20,4 | 207,6 |
| 2 MiB | 2 | Envoy + OCIP | 228,96 | 9,09 | 203,3 | 18,7 / 19,3 | 127,8 |
| 2 MiB | 8 | Squid + c-icap | 307,05 | 11,43 | 342,7 | 78,5 / 92,5 | 223,5 |
| 2 MiB | 8 | Envoy + OCIP | 360,82 | 10,48 | 369,3 | 78,6 / 79,9 | 168,5 |
| 2 MiB | 16 | Squid + c-icap | 270,32 | 12,13 | 320,3 | 158,5 / 204,2 | 228,1 |
| 2 MiB | 16 | Envoy + OCIP | 340,54 | 10,96 | 364,4 | 109,1 / 111,3 | 215,6 |

256 KiB ve iki işçide OCIP’in hızı önceki 183,13 MiB/s’den 194,63 MiB/s’ye çıktı. Aynı koşudaki Squid + c-icap sonucu 192,13 MiB/s idi. OCIP altı koşulun tamamında daha yüksek aktarım hızı ve daha düşük GiB başına CPU süresi gösterdi.

### 256 KiB uzun koşu doğrulaması

Önceki ölçümün ARM64 Docker imajı ve 4 vCPU / 2 GiB sınırları kullanıldı. Yalnızca 256 KiB ham dosyalar ölçüldü. Her işçi sayısı için sekiz çift halinde iki yol da 12 saniye ölçüldü ve sıradaki çiftte çalışma sırası ters çevrildi. Her yolda 96 saniye ve toplam 48 faz kaydedildi. İşçilerin yarısı yükleme, yarısı indirme yaptı.

İki yol ClamAV 1.4.6 sürecini, test imzasını ve önbelleği kapalı tarama politikasını paylaştı. Her faz öncesinde iki yönde engelleme doğrulandı. Başarılı gövdeler SHA-256 ile kontrol edildi ve motor günlüğünde en az bir temiz tarama kaydı arandı. CPU, ağ geçidi, uyarlama süreçleri ve ClamAV toplamıdır. Başarılı aktarım baytlarına bölünerek GiB başına CPU saniyesi hesaplandı.

```sh
docker run --rm --network none --cpus 4 --memory 2g -e OCIP_CURRENT_THREAD=1 \
  ocip-retained-reuse:local python3 examples/clamav/benchmark.py \
  --envoy --envoy-adapter-unix --clamd-file-descriptor --size-kib 256 \
  --seconds 12 --concurrency 2 8 16 --repeats 8
```

Ölçülen imaj kimliği `sha256:506c6803751a8d746a3e60b008708dde2355cc5945ddeb219881d5728e332eb0`.

| İşçi | Squid + c-icap (MiB/s) | Envoy + OCIP (MiB/s) | Hız farkı | CPU sn/GiB ICAP → OCIP | Hızda önde olduğu çift |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 193,11 | 195,35 | %1,2 | 10,85 → 9,95 | 7/8 |
| 8 | 249,30 | 301,25 | %20,8 | 13,52 → 12,04 | 8/8 |
| 16 | 214,58 | 261,76 | %22,0 | 14,58 → 13,44 | 8/8 |

İki işçide çiftler arasındaki fark −%1,1 ile +%2,7 arasında değişti. Sekiz çiftin logaritmik hız oranından hesaplanan yaklaşık %95 eşleştirilmiş t aralığı %0,2 ile %2,1 arasındadır. Bu aralık tek makinedeki sıralı tekrarları özetler. İki işçide, ilk çalışan yol ICAP olduğunda eşleştirilmiş hız farkı ortalama %0,8, OCIP olduğunda %1,5 oldu.

- İki işçide yükleme hızı 101,63 → 97,67 MiB/s.
- İki işçide indirme hızı 91,48 → 97,67 MiB/s.

- Squid + c-icap ile 253.051 denemede 12 başarısız aktarım.
- Envoy + OCIP ile 291.400 denemede 0 başarısız aktarım.

### 256 KiB yükleme ve indirme doğrulaması

Sunucu son mTLS sertifikasının ayrıştırılmış URI kimliğini sertifika baytlarıyla eşleyerek tutuyor. Kimlik doğrulama ve politika yetkilendirmesi her çağrıda uygulanıyor. Sunucu HTTP/2 giriş çerçevesinde bir küçük dosya çağrısının sığabileceği bir üst sınır bildiriyor. ClamAV IDSESSION bağlantıları yanıt tamponlarını yeniden kullanıyor.

Envoy tam çift yönlü akış kullanıyor ve interception ağ geçidinde kalıyor. Ayrı kısa denemelerde Envoy’da tamponlu yükleme rotası ve adaptör ile OCIP arasında mTLS üzerinden Unix soketi, iki işçideki yükleme farkını kapatmadı.

Önceki 256 KiB uzun koşusundaki 4 vCPU ve 2 GiB ARM64 Docker koşulları tekrarlandı. Her işçi sayısı için sekiz çift, yol başına 12 saniye ve dönüşümlü çalışma sırası kullanıldı. Her iki yol ClamAV 1.4.6 sürecini ve aynı önbelleksiz tarama politikasını paylaştı. Her fazda blok denemeleri yapıldı. Başarılı gövdeler SHA-256 ve ClamAV tarama sayısıyla doğrulandı.

```sh
docker build --target envoy-benchmark -f examples/clamav/Dockerfile -t ocip-upload-validation:local .
docker run --rm --network none --cpus 4 --memory 2g -e OCIP_CURRENT_THREAD=1 \
  ocip-upload-validation:local python3 examples/clamav/benchmark.py \
  --envoy --envoy-adapter-unix --clamd-file-descriptor --size-kib 256 \
  --seconds 12 --concurrency 2 8 16 --repeats 8
```

Ölçülen imaj kimliği `sha256:af5cacc2658d7ac0a6e064d6b5a73c53c30cddc19384a2b718cab7171b29dcb1`.

Tabloda sıra Squid + c-icap → Envoy + OCIP.

| İşçi | Yükleme (MiB/s) | İndirme (MiB/s) | Toplam (MiB/s) | CPU sn/GiB |
| ---: | ---: | ---: | ---: | ---: |
| 2 | 101,58 → 98,08 | 91,48 → 98,10 | 193,05 → 196,18 | 10,87 → 9,86 |
| 8 | 134,11 → 147,41 | 113,80 → 153,32 | 247,91 → 300,73 | 13,56 → 12,04 |
| 16 | 111,87 → 123,68 | 102,53 → 138,49 | 214,40 → 262,18 | 14,60 → 13,42 |

İki işçide OCIP yükleme hızı önceki koşudaki 97,67 MiB/s’den 98,08 MiB/s’ye değişti. Aynı koşudaki ICAP’e göre yükleme farkı −%3,4, sekiz çiftin logaritmik hız oranıyla hesaplanan yaklaşık %95 güven aralığı −%4,0 ile −%2,9 oldu. İndirme hızı farkı +%7,2.

- Squid + c-icap ile 252.409 denemede 8 başarısız aktarım.
- Envoy + OCIP ile 291.751 denemede 0 başarısız aktarım.
