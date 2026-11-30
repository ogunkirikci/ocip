# Envoy buffered pilotu

Bu belge OCIP-017 için sürüm, şema kaynağı ve HTTP eşlemesini tanımlar. Matris, OCIP-018 ve OCIP-019 için beklenen davranışları içerir. Özellikle yanıt bloklaması ve gövde boyutu değişikliği, sabit Envoy sürümüyle uçtan uca doğrulanır.

## Envoy sürümü ve şema

Pilot `envoyproxy/envoy:v1.40.2` imajını ve `b2d89e0ae53916f28770771fbdd49c5c99c5c5a2` kaynak commit'ini kullanır. İlk Compose çalıştırmasında çekilen imajın mimarisi ve digest'i kayda alınır. Üretilecek adaptör tipleri `envoy.service.ext_proc.v3.ExternalProcessor/Process` sözleşmesine aittir. [Envoy v1.40.2 sürümü](https://github.com/envoyproxy/envoy/releases/tag/v1.40.2), [Harici işleme servisi](https://www.envoyproxy.io/docs/envoy/v1.40.2/api-v3/service/ext_proc/v3/external_processor.proto)

[`ocip-envoy`](../crates/ocip-envoy/) sürüme sabitlenmiş [descriptor seti](../crates/ocip-envoy/schema/ext-proc-v1.40.2.bin) kullanır. Cargo derlemesi dosya yollarının benzersizliğini, import zincirinin tamlığını ve `Process` yönteminin çift yönlü imzasını doğrular. Tonic istemci ve sunucu tipleri derleme sırasında üretilir. Bu adım şema indirmesi veya Bazel kurulumu gerektirmez. [Üretim kodu](../crates/ocip-envoy/build.rs), [Tonic descriptor üzerinden kod üretimi](https://docs.rs/tonic-prost-build/0.14.6/tonic_prost_build/struct.Builder.html#method.compile_fds)

### Descriptor'ı yeniden üretme

Arşivleri SHA-256 değerleriyle doğrula ve her birini ayrı dizine aç. xDS ve protoc-gen-validate sürümleri Envoy API modülünden alınır. Bazel kayıtlarındaki yamalar derleme yapılandırmasını değiştirir. Protobuf importları `protoc-bin-vendored 3.2.0` paketindeki `libprotoc 31.1` ile gelen `include/` dizininden alınır. [Envoy API bağımlılıkları](https://github.com/envoyproxy/envoy/blob/b2d89e0ae53916f28770771fbdd49c5c99c5c5a2/api/MODULE.bazel), [Üçüncü taraf lisansları](../crates/ocip-envoy/schema/licenses/)

| Arşiv | SHA-256 |
|---|---|
| [Envoy commit arşivi](https://codeload.github.com/envoyproxy/envoy/tar.gz/b2d89e0ae53916f28770771fbdd49c5c99c5c5a2) | `ad1bd25b27dbc59430414d2b016a268e25bf3fc39bb52ceca9230c8dbaa5a568` |
| [xDS ee656c7](https://codeload.github.com/cncf/xds/tar.gz/ee656c7534f5d7dc23d44dd611689568f72017a6) | `49535f3c3370004309da50194c09bbfc528d4702424dd46e7d56a278a3dfc15d` |
| [protoc-gen-validate v1.3.3](https://codeload.github.com/bufbuild/protoc-gen-validate/tar.gz/refs/tags/v1.3.3) | `9e47ef41ec0e269a173a94b6766cc4be4e1a1098fcda040b2f0441c51bfb6ae2` |

Proje kökünden çalıştır. `ENVOY_SOURCE`, `XDS_SOURCE` ve `PGV_SOURCE` açılan arşivlerin köklerini, `PROTOC` ve `PROTOC_INCLUDE` vendored derleyiciyi ve include dizinini gösterir.

```sh
"$PROTOC" -I "$ENVOY_SOURCE/api" -I "$XDS_SOURCE" -I "$PGV_SOURCE" -I "$PROTOC_INCLUDE" \
  --include_imports --descriptor_set_out=crates/ocip-envoy/schema/ext-proc-v1.40.2.bin \
  envoy/service/ext_proc/v3/external_processor.proto
shasum -a 256 crates/ocip-envoy/schema/ext-proc-v1.40.2.bin
cargo test --locked -p ocip-envoy
```

Beklenen descriptor özeti `559d2ee6b077df244de5a702796b77fb1af97cb4ddd1d8fa9c205c8453c8bc92`. Test, üretilen istemci ve sunucu üzerinden HTTP istek ve yanıt gövdesi mesajlarının, istemci girdi akışı açıkken cevaplandığını doğrular. [Çift yönlü RPC testi](../crates/ocip-envoy/tests/ext_proc.rs)

## Pilot profili

| Alan | Değer |
|---|---|
| HTTP kapsamı | Downstream ve upstream HTTP/1.1. Sınama rotası `POST /inspect` ve buna karşılık gelen uygulama yanıtı. |
| Ext-proc kapsamı | Envoy → adaptör HTTP/2 gRPC. İstek ve yanıt başlığı `SEND`, iki gövde `BUFFERED`, iki trailer `SKIP`. |
| OCIP kapsamı | Adaptör → OCIP mTLS. HTTP isteği ve yanıtı için ayrı buffered oturum. |
| İçerik | `identity`, `gzip` veya `br` kodlamalı düz metin, JSON, ham dosya ve multipart. Boş gövde ya da tek, geçerli `content-length` ile çerçevelenmiş gövde. [Medya türü ve karar desteği](protocol.md#mod-ve-içerik-desteği) |
| Boyut | Adaptörün her yön için girdi ve çıktı bütçesi 1 MiB. SDK, OCIP'nin daha düşük etkin sınırını da uygular. |
| Hata kararı | `failure_mode_allow: false`, gözlem modu kapalı, mod geçişi kapalı ve `ImmediateResponse` etkin. Rota bypass yetkisi vermez. |
| Süre bütçesi | Envoy `message_timeout` her ext-proc mesajı için 4 saniye. Adaptörün bir OCIP çağrısı için bütçesi en fazla 3 saniye. OCIP sunucu limiti 2 saniye. Envoy rota bütçesi iki yönü ve upstream süresini kapsar. |

`BUFFERED` modunda gövde bir `HttpBody` mesajıyla iletilir. Envoy, her alınan başlık veya gövde mesajı için tek bir eşleşen cevap bekler. Adaptör, ileride gelecek gövdeyi beklemek için başlık yanıtını bekletmez. `BUFFERED` ve `SEND` birlikteyken gövde dönüşümünde `content-length` yeni bayt sayısıyla eşleşmelidir. [Envoy işleme modları](https://www.envoyproxy.io/docs/envoy/v1.40.2/api-v3/extensions/filters/http/ext_proc/v3/processing_mode.proto), [Ext-proc mesaj ve yanıt kuralları](https://www.envoyproxy.io/docs/envoy/v1.40.2/api-v3/service/ext_proc/v3/external_processor.proto)

Pilot, dolu gövde için tek ve geçerli uzunluk ve trailer'sız çerçeveleme ister. Header-only `end_of_stream` olayı, uzunluk yoksa veya sıfırsa boş gövdeyi doğrular. Gövde beklenirken uzunluk eksikse, uzunluk yinelenmişse veya `trailer` ya da `transfer-encoding` bilgisi gelirse adaptör profili reddeder. Envoy codec'inin hop-by-hop başlıkları kaldırabildiği akışta da dolu gövde için pozitif uzunluk şartı geçerlidir. `HttpBody.end_of_stream=false` veya bildirilen uzunlukla uyuşmayan gövde de reddedilir. Böylece sonradan gelen trailer'lara bağlı bir kararla body callback'i bekletilmez. [Ext-proc HTTP gövdesi](https://www.envoyproxy.io/docs/envoy/v1.40.2/api-v3/service/ext_proc/v3/external_processor.proto#envoy-v3-api-msg-service-ext-proc-v3-httpbody)

Adaptöre iletilecek başlıklar rota gereksinimine göre izin listesine alınır. Pilot için `content-type`, `content-encoding`, `content-length`, `transfer-encoding` ve `trailer` yeterlidir. İstek ve yanıt politikasını adaptörün rota yapılandırması seçer. Kullanıcı başlıkları tenant, politika veya bypass yetkisi vermez. [OCIP kimlik eşlemesi](threat-model.md#mtls-kimlik-eşlemesi), [Envoy başlık iletme kuralları](https://www.envoyproxy.io/docs/envoy/v1.40.0/api-v3/extensions/filters/http/ext_proc/v3/ext_proc.proto#envoy-v3-api-msg-extensions-filters-http-ext-proc-v3-headerforwardingrules)

## Durum eşlemesi

| Envoy olayı | Adaptör işlemi | Envoy'a cevap |
|---|---|---|
| `request_headers` veya `response_headers`, gövde bekleniyor | İlgili yönde medya türü, kodlama ve uzunluğu doğrula. O yön için metadata'yı sakla. | Bu callback'e ait `HeadersResponse`. Geçersiz profil varsa yerel hata veya akış sonlandırma. |
| Başlık mesajında `end_of_stream=true` | İçerik türü yoksa boş gövdeyi `text/plain` olarak temsil et. Aynı yönde OCIP oturumunu boş girdiyle çalıştır. | İzin kararı için eşleşen başlık cevabı. Blok veya hata için yerel cevap veya sonlandırma. |
| `request_body` / `response_body` | Tam gövdeyi bildirilen uzunluğa ve profile karşı doğrula. İlgili yönle bir OCIP çağrısı başlat. SDK geçerli terminali ve gRPC `OK` durumunu doğrulayınca sonucu uygula. | `ALLOW` için değişikliksiz `BodyResponse`. `MODIFY` için aynı `BodyResponse` içinde tam gövde ve başlık mutasyonu. |
| Herhangi bir yönde `BLOCK` | Gövdeyi at ve o yönün iletimini durdur. | Başlıklar commit edilmediyse yerel `403` hedeflenir. Yanıt başladıysa Envoy codec'i yerel yanıt gönderir veya akışı resetler. |
| Envoy akışı bağlantı kopması, cancellation veya süre aşımıyla kapanır | Aktif OCIP future'ını bırak, tamponu serbest bırak ve yeni RPC açma. | Kapanmış akışa ek cevap gönderilmez. |

Dönüşüm, tam gövdeyi ve güncel `content-length` başlığını birlikte değiştirir. Değer yeni gövdenin bayt sayısıdır ve mevcut başlığın yerini alır. Gövde doğrulamasına bağlı `content-md5`, `digest`, `content-digest` ve `repr-digest` değerleri kaldırılır. Yanıt dönüşümünde `etag` de kaldırılır. Boş dönüşümde uzunluk `0` olur. Profilin boş başlangıç girdisinden bir gövde üretmesi bu pilotun dönüşüm kapsamına girmez. [Envoy gövde ve başlık mutasyonu](https://www.envoyproxy.io/docs/envoy/v1.40.2/api-v3/service/ext_proc/v3/external_processor.proto)

## Rust adaptörünü çalıştırma

Referans OCIP sunucusu ve örnek sertifikalar hazırken proje kökünden çalıştır. Örnekte adaptör, isteklerde `test-mask` ve yanıtlarda `test-allow` politikasını kullanır. Envoy, adaptöre yerel HTTP/2 gRPC ile bağlanır. Adaptör, OCIP sunucusuna mTLS üzerinden bağlanır. [Yerel sunucu ve sertifika adımları](README.md#yerel-mtls-denemesi)

```sh
cargo run --locked -p ocip-envoy -- \
  127.0.0.1:5444 https://127.0.0.1:5443 localhost "$ocip_tls_dir" test-mask test-allow
```

`cargo test --locked -p ocip-envoy --lib` iki HTTP yönünün Envoy RPC eşlemesini, gövde uzunluğu ve validator mutasyonlarını, terminal hata yanıtlarını ve iptali bellekte doğrular. `cargo test --locked -p ocip-envoy --test ocip_mtls` referans sunucuyu TCP üzerinden kullanarak gerçek SDK ve mTLS bağlantısını sınar. HTTP codec davranışı Compose pilotunda doğrulanır.

## Buffered Compose pilotu

Compose örneği referans OCIP sunucusu, Envoy v1.40.2, sentetik HTTP upstream'i ve dört adaptör profili kurar. Sadece Envoy dinleyicisi macOS veya Linux hostunun loopback adresine açılır. Compose, iki ayrı paylaşımlı birime yerel mTLS sertifikaları üretir.

```sh
docker compose -f examples/envoy/compose.yaml build ocip
docker compose -f examples/envoy/compose.yaml up -d --wait
printf 'aéb' | curl --fail -H 'Content-Type: text/plain' \
  -H 'X-Pilot-Case: manual' --data-binary @- http://127.0.0.1:18080/inspect
docker compose -f examples/envoy/compose.yaml down --volumes
```

`/inspect` iki yönde maskeleme uygular ve bu örnekte HTTP yanıtı `rXply` olur. `/allow` iki yönde izin verir. `/request-block` istek gövdesini upstream'e ulaşmadan engeller. `/response-block` upstream yanıt gövdesini istemciye iletmez.

`bash examples/envoy/smoke.sh` ayrı bir Compose projesi kurar, HTTP yanıtlarını ve upstream'in kaydettiği sentetik gövdeleri karşılaştırır, ardından kendi konteynerlerini ve sertifika birimlerini kaldırır. Test, iki yönde kararları ve uzunluk değişikliklerini, boş gövdeyi, 1 MiB sınırını, iki yönde bağlantı kopmasını, OCIP zaman aşımını ve adaptör yokluğunu kapsar. Zaman aşımında Envoy üzerinden `504`, adaptör bağlantısı açılamadığında `500` beklenir. [Compose tanımı](../examples/envoy/compose.yaml) · [Smoke testi](../examples/envoy/smoke.sh)

Linux ARM64 doğrulamasında Envoy v1.40.2, pilot imajı ve aynı HTTP testleri izole bir Docker loopback ağında çalıştırıldı. Yanıt bloğu `403` ve sıfır gövde baytıyla sonuçlandı. Zaman aşımı `504`, adaptör yokluğu `500` döndürdü. Envoy ve Compose yapılandırmaları da doğrulandı. Compose servislerinin tek komutla başlatılması bu oturumdaki Docker soket kısıtı nedeniyle açık.

## Büyük multipart yükleme rotası

Compose örneğindeki `/multipart-stream` ve `/multipart-stream-block` rotaları, HTTP istek gövdesi için Envoy `FULL_DUPLEX_STREAMED` ve ayrı `ocip-envoy --multipart-streaming` adaptörü kullanır. Girdi ve çıktı sınırı 16 MiB’dır. Adaptör, OCIP’nin kararı kesinleşene kadar çıktı parçalarını geçici dosyada tutar. Ağ geçidi upstream başlıklarını daha erken gönderebilir. Dosya baytları yalnızca onaydan sonra iletilir. Gövde dönüşebildiği için Envoy ile upstream arasında uzunluk aktarım sırasında yeniden çerçevelenir ve gövde özetleri kaldırılır. Bu rotalar HTTP isteğindeki yüklemeyi denetler. [Envoy body modları](https://www.envoyproxy.io/docs/envoy/v1.40.0/api-v3/extensions/filters/http/ext_proc/v3/processing_mode.proto)

`bash examples/envoy/smoke.sh`, 1 MiB üzerindeki bir formun maskeleme sonrası dosya baytlarını, dosyanın sonundaki eşleşmeyi ve eksik kapanış sınırını sınar. Engellenen örneklerde origin’in hiçbir gövde öneki almadığını denetler.

## Ham dosya streaming rotaları

`ocip-envoy --file-streaming` bir RPC’de istek veya yanıt gövdesini tarar. Compose örneğindeki `/file-upload` rotası istek için, `/file-download` rotası yanıt için `FULL_DUPLEX_STREAMED` kullanır. Taranan yönde başlık ve trailer modu `SEND` olmalıdır. Profil `identity`, `gzip` ve `br` kodlamalı dosyalarda 16 MiB’a kadar geçerlidir. Adaptör başlığı ve özgün gövdeyi son karara kadar bekletir. Smoke testi her iki yönde temiz dosyaların özgün baytlarını ve geç eşleşmede gövdeden sıfır bayt iletildiğini kontrol eder.

`identity` kodlamalı ham dosyalarda adaptör, Envoy gövde parçalarını OCIP istemcisine doğrudan okutur. Özgün gövde 2 MiB’a kadar bellekte saklanabilir. Bu aşamanın süreç genelindeki bellek bütçesi 32 MiB’dır. Daha büyük dosyalar ve bütçe dolduğunda gelen dosyalar geçici diskte saklanır. Boyutu bilinmeyen gövde bellek sınırını geçtiğinde diske taşınır. İletim son `ALLOW` kararı ve başarılı gRPC kapanışından sonra başlar.

Compose pilotundaki ham dosya adaptörü `--file-preview` ile çalışır. Bu mod, `identity` kodlamalı ham dosyaların ilk 8 KiB’ını doğrudan OCIP’e gönderir. Envoy, erken engellemede veya tam denetim sonunda verilen kararı uygular. Kesin onay gelene kadar dosya gövdesi ağ geçidinde bekler. `--file-streaming` ile ham dosya akışı doğrudan tam denetimle başlar. [Önizleme sözleşmesi](protocol.md#yerel-ham-dosya-önizlemesi)

## WebSocket mesaj denetimi

Compose pilotunda dört Envoy dinleyicisi aynı WebSocket denetim adaptörüne bağlanır.

| Adres | Bağlantı |
| --- | --- |
| `127.0.0.1:18080/ws` | HTTP/1.1 Upgrade |
| `127.0.0.1:18083/ws` | Şifresiz HTTP/2 Extended CONNECT |
| `127.0.0.1:18084/ws` | TLS üzerinden HTTP/2 Extended CONNECT, ALPN `h2` |
| `127.0.0.1:18085/ws` (UDP) | QUIC üzerinden HTTP/3 Extended CONNECT, ALPN `h3` |

TLS dinleyicisi `h2` sunan istemcileri kabul eder ve TLS’i Envoy’da sonlandırır. Pilot sertifikası `envoy`, `localhost` ve `127.0.0.1` adlarını kapsar. Yerel istemcinin güven deposuna eklemek için pilot CA sertifikasını Compose çalışırken `docker compose -f examples/envoy/compose.yaml cp origin:/gateway-ca/ca.pem ./envoy-pilot-ca.pem` ile alabilirsin. Envoy adaptöre dahili HTTP/2 üzerinden, adaptör de origin’e HTTP/1.1 WebSocket ile bağlanır. [RFC 8441](https://www.rfc-editor.org/rfc/rfc8441.html) · [Envoy HTTP yükseltmeleri](https://www.envoyproxy.io/docs/envoy/v1.40.2/intro/arch_overview/http/upgrades) · [Envoy TLS bağlamı](https://www.envoyproxy.io/docs/envoy/v1.40.0/api-v3/extensions/transport_sockets/tls/v3/tls.proto)

Envoy, TLS üzerinden HTTP/2 yanıtlarına `Alt-Svc: h3=":18085"; ma=300` ekler. Compose, `OCIP_ENVOY_H3_PORT` ile farklı bir UDP portu yayımlandığında duyuruyu o porta göre üretir. Tarayıcı `https://localhost:18084/` adresinden duyuruyu alır ve aynı origin’in WebSocket bağlantısı için UDP dinleyicisini kullanabilir. QUIC ve TCP/TLS dinleyicileri aynı pilot sertifikasını kullanır. Envoy QUIC’i sonlandırır ve WebSocket tünelini mevcut dahili HTTP/2 Extended CONNECT rotasından adaptöre iletir. [RFC 9220](https://www.rfc-editor.org/rfc/rfc9220.html) · [Envoy HTTP/3 yapılandırması](https://www.envoyproxy.io/docs/envoy/v1.40.2/intro/arch_overview/http/http3)

Adaptör parçalanmış veri çerçevelerini tamamlanmış uygulama mesajına dönüştürür ve her mesajı gRPC/mTLS üzerinden ayrı bir OCIP `Inspect` oturumuyla denetler. Bağlantının açılması, HTTP/2 akış kontrolü ve WebSocket çerçevelerinin işlenmesi ağ geçidinde kalır.

| Konu | Pilot davranışı |
| --- | --- |
| Yön | İstemci → origin için `REQUEST`, origin → istemci için `RESPONSE` politikası. |
| Veri | Mesaj başına en fazla 1 MiB. Metin `text/plain`, ikili veri `application/octet-stream` olarak denetlenir. |
| İzin ve değiştirme | Doğrulanmış `ALLOW` sonrası özgün mesaj iletilir. Uygun metin politikaları `MODIFY` döndürebilir. |
| Blok ve hata | Bloklanan mesajın hiçbir çerçevesi gönderilmez. Bağlantılar blokta `1008`, denetim hatasında `1011` koduyla kapatılır. |
| Kontrol çerçeveleri | Ping ve Pong her bağlantıda yerel olarak işlenir. Close karşı bağlantıya aktarılır. |
| Origin | Adaptör sabit ve özel ağdaki bir `ws://` adresine bağlanır. Alt protokol ve mesaj sıkıştırması bu pilotun kapsamı dışındadır. |

```sh
cargo run --locked -p ocip-envoy -- --websocket --h2-listen 127.0.0.1:5452 \
  127.0.0.1:5451 https://127.0.0.1:5443 localhost "$ocip_tls_dir" \
  test-block-on-match test-block-on-match ws://127.0.0.1:18082/ws
```

`bash examples/envoy/smoke.sh`, dört dinleyicide de iki yönlü parçalı metin ve ikili veri iletimini, engellemede sıfır veri çerçevesini, Ping/Pong ve Close davranışını ve OCIP kesintisini doğrular. HTTP/2 ve HTTP/3 istemcileri Extended CONNECT ayarının ilan edilmesini, `200` ile açılan tüneli ve 96 KiB’lik parçalı ikili mesajın iki yönde iletilmesini kontrol eder. TCP/TLS testi ALPN ile `h2` seçimini, QUIC testi ise sertifika doğrulamasını ve ALPN ile `h3` seçimini denetler. [HTTP/2 smoke testi](../examples/envoy/websocket_h2.py) · [HTTP/3 smoke testi](../examples/envoy/websocket_h3.py)

`bash examples/envoy/browser-smoke.sh`, Node.js 22+ ve yerel Chrome ile gerçek tarayıcıdaki `WebSocket` API’sini sınar. Chrome yolu `CHROME_BIN` ile ayarlanabilir. Test geçici bir tarayıcı profili açar, pilot sertifikasını açık anahtar özetiyle eşler ve `EnableWebsocketsOverHttp3` özelliğini açar. İlk HTTP/2 yanıtında Alt-Svc başlığını, sonraki istekte `h3` kullanımını ve tüm WebSocket oturumlarının Envoy kayıtlarında HTTP/3 olarak görünmesini kontrol eder. Tarayıcı ve origin sayaçları her iki yönde bloklanan metin ve ikili mesajlardan sıfır veri çerçevesi iletildiğini doğrular. [Tarayıcı smoke testi](../examples/envoy/browser-smoke.sh)

Güvenilir TLS sertifikasıyla çalışan bir pilotta tarayıcı varsayılanlarını sınamak için `node examples/envoy/websocket_browser.mjs https://<pilot-host>:18084 <duyurulan-udp-portu>` komutunu sertifika dosyası argümanı olmadan çalıştır. Bu mod Chrome’un normal TLS doğrulamasını ve varsayılan özellik ayarlarını kullanır. Chrome ağ kaydında her WebSocket’in HTTP/3 `CONNECT` başlıkları aranır. Chrome `157.0.8103.79` kaynak kodunda HTTP/3 WebSocket taşıması varsayılan olarak kapalıdır. [Chrome 157 özellik tanımı](https://chromium.googlesource.com/chromium/src/+/6dc9bc3bdaea5c35ed6d41fceab2f7a3a2227c4f/net/base/features.cc)

## Gözlem adaptörü

Gözlem için adaptörü ayrı bir portta başlat. İstek ve yanıt politikalarını aynı gözlem işçisi yön bilgisine göre seçer. Bu örnekte işçi, istek için olası maskelemeyi ve yanıt için olası bloğu sayar.

```sh
cargo run --locked -p ocip-envoy -- --observe \
  127.0.0.1:5445 https://127.0.0.1:5443 localhost "$ocip_tls_dir" test-mask test-block
```

Envoy'un gözlem filtresinde aşağıdaki ayarları kullan. `ocip_observe` kümesi adaptörün gözlem portuna bağlanan bir HTTP/2 gRPC kümesidir. Envoy bu modda adaptörün yanıtını beklemeden trafik ilerletir. `failure_mode_allow: true` gözlem bağlantısı açılamadığında veya koptuğunda da iletimin sürmesini sağlar. Bu ayar gözlem filtresine aittir. [Envoy gözlem modu](https://www.envoyproxy.io/docs/envoy/latest/api-v3/extensions/filters/http/ext_proc/v3/ext_proc.proto#envoy-v3-api-field-extensions-filters-http-ext-proc-v3-externalprocessor-observability-mode)

```yaml
name: envoy.filters.http.ext_proc
typed_config:
  "@type": type.googleapis.com/envoy.extensions.filters.http.ext_proc.v3.ExternalProcessor
  grpc_service:
    envoy_grpc:
      cluster_name: ocip_observe
  observability_mode: true
  failure_mode_allow: true
  processing_mode:
    request_header_mode: SEND
    response_header_mode: SEND
    request_body_mode: STREAMED
    response_body_mode: STREAMED
    request_trailer_mode: SEND
    response_trailer_mode: SEND
  forward_rules:
    allowed_headers:
      patterns:
        - exact: content-type
        - exact: content-encoding
        - exact: content-length
```

Adaptör istek ve yanıt gövdesini birbirinden bağımsız birleştirir. Örnek başına sınır 8 KiB, eşzamanlı gözlem akışı sınırı 64'tür. Gövde sonu veya trailer gelince geçerli düz metin örneği SDK kuyruğuna bırakılır. Büyük, eksik veya desteklenmeyen örnekler atılır. Adaptör `ProcessingResponse` üretmez. SDK'daki kuyruk düşmeleri ve denetim hataları, adaptördeki örnek ve akış retlerinden ayrı sayılır. [Adaptör kodu](../crates/ocip-envoy/src/observe.rs)

Linux ARM64 smoke testinde Envoy v1.40.2 ile `POST /inspect` çağrısı özgün UTF-8 içeriğini upstream'e iletti ve aynı içerikle HTTP 200 döndü. OCIP, istek için bir olası maskeleme ve yanıt için bir olası blok kaydetti. Adaptör durdurulduktan sonra aynı çağrı ve içerik tekrar HTTP 200 ile tamamlandı. Kullanılan Envoy imajının digest'i `sha256:8de97e654644827d62afdbf7e1d3dc9fee01a8690d410dd1c63a30dc6b6cecbb`.

## Uyumluluk ve kabul matrisi

| Senaryo | Kabul kanıtı |
|---|---|
| İstek `ALLOW` | Upstream gövdeyi ve doğru uzunluğu alır. Tek OCIP `REQUEST` oturumu gözlenir. |
| Yanıt `ALLOW` | Downstream upstream gövdesini alır. Ayrı bir OCIP `RESPONSE` oturumu gözlenir. |
| İstek `MODIFY` | Upstream yalnızca değiştirilmiş gövdeyi alır. `content-length` yeni bayt sayısıdır. |
| Yanıt `MODIFY` | Downstream yalnızca değiştirilmiş gövdeyi alır. Gövdeye bağlı eski validator başlıkları bulunmaz. |
| İstek `BLOCK` | Upstream hedef gövde baytı almaz. İstemci yerel `403` alır. |
| Yanıt `BLOCK` | Downstream korunan gövdeden sıfır bayt alır. Yerel cevap ya da reset ayrı raporlanır. Başlık commit durumu ölçülür. |
| Boş gövde | Başlık-only sonlanma için tam bir boş denetim oturumu açılır. Gövde callback'i beklenmez. |
| Desteklenmeyen medya, kodlama veya çerçeveleme | İstek yönünde uygun `400` veya `415` yerel hata, yanıt yönünde yerel hata veya reset. Gövde denetim atlanarak iletilmez. |
| Boyut aşımı | İstek yönünde `413` hedeflenir. Yanıt yönünde güvenli sonlandırma gözlenir. Envoy'un kendi buffer limiti önce tetiklenirse gerçek durum kodu veya reset kaydedilir. |
| OCIP timeout, kapalı adaptör veya terminal gRPC kaybı | Fail-closed. İletilecek özgün veya dönüştürülmüş gövde üretilmez. Timeout ve başarısız kapanış gerekçeleri ayrı ölçülür. |
| İstemci veya upstream kopması | Aktif OCIP çağrısı iptal edilir. Oturum kotası ve tamponlar geri kazanılır. |

Yanıt bloklaması için HTTP durum kodu tek başına kabul kanıtı sayılmaz. Test downstream'in gerçekten aldığı gövdeyi kontrol eder. Gövde baytı sızdıran bir filtre yerleşimi veya codec davranışı görülürse o profil pilotta desteklenmiş sayılmaz. [Envoy `ImmediateResponse` davranışı](https://www.envoyproxy.io/docs/envoy/v1.40.2/api-v3/service/ext_proc/v3/external_processor.proto#envoy-v3-api-msg-service-ext-proc-v3-immediateresponse)
