# ICAP uyumluluk köprüsü

`ocip-icap`, yalnızca ICAP konuşan ağ geçitleri için ayrı bir Rust çalıştırılabilir dosyasıdır. Ağ geçidi HTTP isteğini ve yanıtını karşılar, ICAP çağrısını yapar ve sonucu uygular. Köprü, kapsüllenmiş HTTP gövdesini Rust SDK üzerinden tek bir OCIP buffered oturumuna dönüştürür. OCIP sunucusuna bağlantı gRPC ve mTLS kullanır. [ICAP sözleşmesi](https://www.rfc-editor.org/rfc/rfc3507.html)

```text
Ağ geçidi -- ICAP/1.0 --> ocip-icap -- OCIP/gRPC + mTLS --> Denetim servisi
```

## Yerel çalıştırma

Proje kökünde demo sertifikalarını üret ve OCIP referans sunucusunu başlat.

```sh
icap_tls_dir=$(mktemp -d)
bash examples/local/generate-certs.sh "$icap_tls_dir"
cargo build --locked -p ocip-server -p ocip-icap
target/debug/ocip-server 127.0.0.1:5443 "$icap_tls_dir" &
target/debug/ocip-icap 127.0.0.1:1344 https://127.0.0.1:5443 localhost \
  "$icap_tls_dir" test-mask test-block
```

İki servis URI'si `icap://127.0.0.1:1344/reqmod` ve `icap://127.0.0.1:1344/respmod` olur. Son iki komut satırı parametresi sırasıyla istek ve yanıt politikasıdır. Köprü, ICAP başlıklarından gelen kimlik ve politika bilgilerini yetki girdisi olarak kullanmaz. ICAP bağlantısı düz TCP kullanır ve istemci kimlik doğrulaması yoktur. Dinleyiciyi yalnızca yetkili ağ geçitlerinin erişebildiği bir adrese bağla. Köprü yeniden başladığında ICAP servis etiketi (`ISTag`) yenilenir. [ICAP servis etiketi](https://www.rfc-editor.org/rfc/rfc3507.html#section-4.7)

Aşağıdaki Squid örneği her iki aşamada denetim uygular. `bypass=off`, köprü hatasında Squid'in özgün içeriği iletmesini engeller. [Squid ICAP yapılandırması](https://www.squid-cache.org/Doc/config/icap_service/)

```squid
icap_enable on
icap_preview_enable on
icap_service ocip_req reqmod_precache icap://127.0.0.1:1344/reqmod bypass=off
icap_service ocip_res respmod_precache icap://127.0.0.1:1344/respmod bypass=off
adaptation_access ocip_req allow all
adaptation_access ocip_res allow all
```

## Destek matrisi

| Özellik | v1alpha1 köprü davranışı |
| --- | --- |
| `OPTIONS` | Her URI kendi yöntemini, `204` desteğini ve 1.024 baytlık preview boyutunu bildirir. |
| `REQMOD` ve `RESPMOD` | `REQUEST` ve `RESPONSE` yönlerine eşlenir. Denetlenen HTTP başlığı zorunludur. `RESPMOD` isteğin başlığını da taşıyabilir. Ofsetler ve chunk sınırları doğrulanır. |
| Preview | Tam preview `ieof` ile doğrulanır. Eksik preview için `100 Continue` gönderilir ve karar gövdenin tamamı alındıktan sonra verilir. |
| `ALLOW` | İstemci `Allow: 204` bildirdiyse veya preview gövdenin tamamını içeriyorsa ICAP `204` döner. Diğer durumlarda özgün HTTP mesajı ICAP `200` ile döner. |
| `MODIFY` | Düz metin, JSON ve uygun multipart form alanları için ICAP `200` içinde değiştirilmiş gövde ve güncel `Content-Length` döner. Artık geçerli olmayan gövde özetleri ve yanıtın `ETag` başlığı kaldırılır. Ham dosya dönüşümü isteyen politika reddedilir. |
| `BLOCK` | ICAP `200` içinde boş gövdeli HTTP `403` döner. |
| OCIP hatası | Geçersiz içerik için ICAP `415`, servis ve politika hataları için ICAP `502` döner. Köprü bağlantıyı kapatır. Kullanıcıya gösterilen HTTP hatasını ağ geçidi üretir. |
| İçerik ve limitler | `identity`, `gzip` veya `br` kodlamalı düz metin, JSON, ham dosya ve multipart form gövdeleri. Buffered gövde başına 1 MiB, ham dosya ve multipart streaming için 16 MiB, ICAP başlıkları ve birleşik HTTP başlıkları için ayrı 16 KiB, en fazla 64 bağlantı ve işlem başına 45 saniye. Gövde limitleri hem sıkıştırılmış hem açılmış baytlar için uygulanır. [Desteklenen medya türleri](protocol.md#mod-ve-içerik-desteği) |
| Kapsam dışı | Zincirlenmiş HTTP içerik kodlamaları, iç içe multipart, köprüde arşiv açma, trailer, `ieof` dışındaki chunk uzantıları, tüneller, ICAP bağlantısında TLS ve gözlem modu. Parçalı HTTP yanıtlarında gövde dönüşümü desteklenmez. |

## Büyük ham dosya ve multipart gövdeleri

Bildirilen gövde boyutu 1 MiB’ı aştığında, boyut bildirilmediğinde veya gövde `gzip` ya da `br` ile kodlandığında köprü ham dosya ve multipart verisini `REQMOD` ve `RESPMOD` yönlerinde 16 MiB sınırıyla OCIP streaming oturumuna aktarır. Sıkıştırılmış gövde önce geçici dosyaya alınır ve sınırlı olarak açılır. Multipart metin ve JSON alanlarının boyut sınırı 64 KiB’dır. Karar doğrulandıktan sonra köprü, uygun durumda `204` döner ya da onaylanan baytları ICAP parçalarıyla iletir. Blok veya hata oluştuğunda geçici çıktı atılır. [ClamAV karşılaştırması](clamav.md#gerçek-icap-karşılaştırması)

`identity` kodlamalı ham dosyada köprü, tarama sürerken özgün baytları geçici dosyada saklar. `204` zaten kullanılabiliyorsa özgün gövde Squid’de kalır. OCIP sunucusu özgün baytların kullanılmasını onaylayan profili müzakere ettiğinde gövdeyi köprüye geri göndermez. Köprü yalnızca geçerli `ALLOW` ve gRPC kapanışından sonra `204` verir ya da saklanan dosyayı oynatır.

Linux’ta köprü, onaylanan geçici dosyayı `sendfile` ile ICAP soketine aktarır. Desteklenmeyen bir dosya veya sokette taşınabilir kopyalama yolu kullanılır. Her iki yol da aynı gövde uzunluğunu ve ICAP çerçevelemesini korur.

## Davranış eşdeğerliği

Squid 7.8, aynı sentetik HTTP işlemlerini bağımsız RFC 3507 test servisine ve OCIP köprüsüne ayrı ayrı gönderdi. Her yönde HTTP durum kodu ve iletilen denetimli gövde karşılaştırıldı. Servis hatasında Squid kendi hata sayfasını üretti. Bu vakada karşılaştırma, HTTP durumunu ve denetlenen içeriğin iletilmediğini doğruladı.

| Gövde | REQMOD ve RESPMOD sonucu |
| --- | --- |
| UTF-8 düz metin | İzin ve maskeleme `201`, blok `403`, servis hatası `500`. |
| 16 KiB üstü UTF-8 düz metin | Preview sonrası maskeleme `201`, iki tarafta aynı çıktı baytları. |
| 16 KiB üstü `application/problem+json` | İzin ve dize değeri maskeleme `201`, blok `403`, servis hatası `500`. |
| 16 KiB üstü `application/octet-stream` | İzin `201` ve özgün baytlar, koşulsuz veya ham bayt eşleşmesiyle blok `403`, servis hatası veya dosya maskeleme isteği `500`. |
| 16 KiB üstü `multipart/form-data` | İzin veya yalnızca form alanı maskelemesi `201`, koşulsuz blok ya da dosya eşleşmesiyle blok `403`, servis hatası veya eksik kapanış sınırı `500`. |

1 MiB üzerindeki multipart için 12, tüm profiller için toplam 52 Squid vakası eşleşti. Büyük formlar yaklaşık 1,25 MiB ikili dosya içeriyordu. İzin ve maskelemede iletilen gövde baytları, geç dosya eşleşmesi ve bozuk kapanışta ise gövdenin engellendiği doğrulandı. Bloklanan veya hata veren REQMOD işlemlerinin origin'e ulaşmadığı da doğrulandı.

Rust entegrasyon testi, gerçek OCIP sunucusu ve mTLS bağlantısıyla doğrudan SDK kararlarını köprünün ICAP yanıtlarına karşı doğrular. Preview devamı, değişikliksiz `200`, kalıcı bağlantı, bozuk kapsülleme, geçersiz JSON, eksik multipart kapanışı ve OCIP sunucusu kapandıktan sonraki hata davranışını sınar. Ham dosya vakaları 16 MiB yüklemeyi, uzunluğu bildirilmemiş indirmeyi, geç eşleşmede bloğu ve 16 MiB üzerindeki gövdenin reddini kapsar. Squid testi için Python 3.9+, OpenSSL ve ICAP destekli bir Squid çalıştırılabilir dosyası gerekir.

```sh
cargo test --locked -p ocip-icap
cargo build --locked -p ocip-icap -p ocip-server
python3 examples/icap/squid-parity.py --squid "$(command -v squid)"
python3 examples/icap/squid-parity.py --profile multipart-stream --squid "$(command -v squid)"
```
