# OCIP v1alpha1 protokolü

## Kapsam

Bu taslak, OCIP'nin buffered, streaming ve observe profillerini tanımlar. Protokol, bir uygulama mesajının gövdesini denetim sunucusuna taşır ve etkin moda göre karar, dönüşüm çıktısı veya gözlem sonucu döner. Rust referans uygulaması bu sözleşmeyi Protobuf ve çift yönlü gRPC ile uygular.

MVP'de her `Inspect` RPC'si tek oturum ve tek denetim birimi taşır. Bir HTTP değişiminin istek ve yanıt gövdeleri iki ayrı denetim birimidir. Her ikisinin denetlenmesi gerekiyorsa adaptör ayrı oturum açar. Gövdenin parçalara bölünmesi oturum kapsamını değiştirmez.

Trafiği karşılayan ağ geçidi, isteği ve yanıtı ilgili tarafa iletir ve denetim kararını uygular. Gerektiğinde TLS sonlandırma da ağ geçidinin sorumluluğundadır. ICAP geçişinde `REQMOD` ve `RESPMOD` denetim noktaları sırasıyla OCIP'nin `REQUEST` ve `RESPONSE` yönlerine karşılık gelir.

## Protobuf ağ sözleşmesi

Buffered MVP'nin ağ tanımı `/ocip.v1alpha1.ContentInspectionService/Inspect` çift yönlü RPC'sidir. İstemci `InspectRequest`, sunucu `InspectResponse` zarflarını gönderir. Her zarf tam bir uygulama mesajı taşır. Boş zarf protokol ihlalidir. [Protobuf şeması](../proto/ocip/v1alpha1/inspection.proto)

- `SessionStart.session_id`, istemcinin yeni oturum için ürettiği 16 baytlık opaque referanstır. `SessionComplete.audit_id` sunucunun ürettiği 16 baytlık audit referansıdır. Her iki alan da kimlik doğrulama ve politika seçimi dışında kalır. `policy_ref` yetkili politika isteğini taşır. `content_type` medya türünü ve varsa charset parametresini içerir. `content_encoding` MVP'de `identity` değerini alır.
- `SessionAccepted`, etkin modu, etkin limitleri ve sabitlenen politika sürümünü bildirir. `max_chunk_bytes` her iki yönde tek parçanın yük sınırıdır. `max_input_bytes` ve `max_output_bytes` oturum toplamlarını ölçer. `idle_timeout_ms` boşta kalma sınırıdır. `session_timeout_ms`, sunucu bütçesi ile gRPC `grpc-timeout` başlığındaki istemci bütçesinden kısa olanı milisaniyeye yukarı yuvarlayarak bildirir. Sunucu kesin süreyi uygulamaya devam eder. Geçersiz veya birden fazla süre başlığı protokol ihlalidir. [gRPC HTTP/2 sözleşmesi](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-HTTP2.md#requests)
- `SessionComplete.output_bytes`, `MODIFY` ve streaming `ALLOW` için zorunludur. Açıkça gönderilen sıfır, boş çıktı anlamına gelir. `ERROR` bilinen bir `ErrorReason` gerektirir. Diğer eylemlerde neden varsayılan `ERROR_REASON_UNSPECIFIED` değerinde kalır. gRPC hata nedenleri `ocip-error-reason` trailer alanında sabit metin değerleridir.

## Terminoloji

| Terim | Anlamı |
|---|---|
| Denetim birimi | Tek bir politika kararına tabi olan bir gövdenin tamamı. Sıfır baytlık bir gövde de denetim birimidir. |
| Oturum | Bir denetim biriminin kabulü, aktarımı ve sonuçlandırılması için kullanılan tek `Inspect` RPC'si. |
| Yön | Uygulama mesajının rolü. `REQUEST` isteği, `RESPONSE` yanıtı belirtir. gRPC akışının gönderim yönünden bağımsızdır. |
| İşleme modu | Gövdenin nasıl inceleneceğini ve denetim sonucunun iletimi etkileyip etkilemediğini belirleyen profil. |
| OCIP istemcisi | `Inspect` RPC'sini başlatan ve sonucu doğrulayan bileşen. SDK, adaptör ve CLI tarafından kullanılabilir. |
| OCIP sunucusu | Denetim birimini alan, yetkili politikayı uygulayan ve kararı dönen bileşen. |
| Adaptör | Uygulama gövdesini ve desteklenen metadata'yı OCIP'ye eşleyen ve kararı uygulama katmanında uygulayan bileşen. HTTP başlıkları, çerçeveleme ve hedefe iletim adaptörün sorumluluğundadır. |
| Hedef | Uygulama gövdesini alan taraf. HTTP isteğinde upstream servis, HTTP yanıtında downstream istemcidir. |

## Mod ve içerik desteği

**Kabul** satırları, metadata ve gövdenin MVP profilinde işlenebilir olduğunu belirtir. Nihai içerik kararı yetkilendirme, kaynak sınırları ve politikaya bağlıdır.

| İstenen mod | İçerik türü | Kodlama ve gövde | MVP davranışı |
|---|---|---|---|
| `BUFFERED` | `text/plain`, charset yok veya `UTF-8` | `identity`, geçerli UTF-8 | Kabul. Politika gövdenin tamamını inceler. |
| `BUFFERED` | `text/plain`, charset yok veya `UTF-8` | `identity`, sıfır bayt | Kabul. Politika boş denetim birimine uygulanır. |
| `BUFFERED` | `text/plain`, charset yok veya `UTF-8` | `identity`, geçersiz UTF-8 | İçerik doğrulama hatası. |
| `BUFFERED` | `text/plain`, UTF-8 dışında açık charset | Herhangi | Desteklenmeyen charset. |
| `BUFFERED` | Herhangi bir tür | `identity` dışındaki içerik kodlaması | Desteklenmeyen kodlama. |
| `BUFFERED` | `application/json` veya `application/*+json` | `identity`, tek geçerli UTF-8 JSON dokümanı | İzin, blok ve JSON dize değeri dönüşümü. Charset varsa UTF-8 olmalıdır. |
| `BUFFERED` | `application/octet-stream`, `application/pdf`, `application/zip`, somut `image/*`, `audio/*` veya `video/*` türü | `identity`, ham baytlar | İzin veya blok. Dönüşüm isteyen dosya politikası `FAILED_PRECONDITION/UNSUPPORTED_PROFILE` ile reddedilir. |
| `BUFFERED` | `multipart/form-data; boundary=…` | `identity`, tek düzey form | İzin, blok, ham dosya eşleşmesi ve UTF-8 metin veya JSON alanı maskeleme. |
| `BUFFERED` | Eksik veya listede bulunmayan tür | `identity` | Desteklenmeyen içerik türü. |
| `STREAMING` | `text/plain`, charset yok veya `UTF-8` | `identity`, geçerli UTF-8 | Güvenli önek yayımına uygun politikalar için kabul. |
| `STREAMING` | `application/octet-stream`, `application/pdf`, `application/zip`, somut `image/*`, `audio/*` veya `video/*` türü | `identity`, ham baytlar, en fazla 16 MiB | İstek ve yanıt yönünde izin veya blok. Dosya gövdesi değiştirilmez. |
| `STREAMING` | `multipart/form-data; boundary=…` | `identity`, tek düzey form, en fazla 16 MiB | İzin, form alanı maskeleme, blok ve ham dosya eşleşmesi. Girdi ve çıktı baytları kademeli aktarılır. |
| `OBSERVE` | `text/plain`, charset yok veya `UTF-8` | `identity`, geçerli UTF-8 | Kabul. Sunucu varsayımsal kararı bildirir. |
| Belirtilmemiş veya tanınmayan mod | Herhangi | Herhangi | Geçersiz oturum parametresi. |

Rust referans uygulamasında açıkça istenen `BUFFERED` oturumunun girdi ve çıktı üst sınırı ayrı ayrı 1 MiB (1.048.576 bayt) olur. Düz metin `STREAMING`, `OBSERVE` ve düz metin streaming isteğinden müzakere edilen buffered alternatif 8 KiB girdi sınırını korur. Ham dosya ve multipart `STREAMING` için girdi ve çıktı sınırları ayrı ayrı 16 MiB’dır. İstemci her oturum için `SessionAccepted` ile bildirilen etkin sınırları uygular.

OCIP istemcisi yönü, modu ve içerik türünü açıkça bildirir. HTTP adaptörü OCIP’e açılmış gövdeyi `identity` olarak bildirir. Doğrulanmış sıfır baytlık bir HTTP gövdesinde içerik türü yoksa adaptör bunu `text/plain` olarak temsil edebilir. Açıkça belirtilen tür, charset ve kodlama değerleri profil kontrollerinden geçer.

### HTTP gövde sıkıştırması

ICAP köprüsü ve Envoy enforcement adaptörleri HTTP istek ve yanıtlarında tek bir `gzip` veya `br` içerik kodlamasını açar. OCIP oturumuna açılmış gövde ve `content_encoding=identity` gönderilir. İzin kararında özgün sıkıştırılmış gövde korunur. Değişiklik kararında gövde özgün kodlamayla yeniden sıkıştırılır ve aktarım uzunluğu güncellenir. Gövde özetleri ve değişen yanıtın doğrulayıcıları geçersizleştirilir. [HTTP Content-Encoding](https://www.rfc-editor.org/rfc/rfc9110.html#section-8.4)

Tamponlu akışta sıkıştırılmış giriş, açılmış giriş ve yeniden kodlanan çıktı ayrı ayrı 1 MiB ile sınırlıdır. Ham dosya ve multipart akış rotalarında aynı sınırlar 16 MiB’dır ve ara gövdeler geçici dosyalara yazılır. Bozuk ve limit aşan gövdeler hedefe iletilmez. Zincirlenmiş içerik kodlamaları ve sıkıştırılmış gözlem örnekleri kapsam dışındadır.

Düz metin ve JSON, birleştirilmiş gövde üzerinde UTF-8 olarak doğrulanır. Geçerli bir UTF-8 karakterinin baytları birden fazla içerik parçasına yayılabilir. JSON maskeleme çözülmüş dize değerlerine uygulanır. Nesne anahtarları, sayı gösterimleri ve değiştirilmeyen kaynak bölümleri korunur. Geçersiz veya fazla iç içe JSON, `ERROR/INVALID_CONTENT` döndürür. Ham dosya profili keyfi ikili baytları kabul eder ve izin veya blok kararı üretir. Referans sunucu ham bayt eşleşmesini ve ClamAV taramasını destekler. [JSON sözleşmesi](https://www.rfc-editor.org/rfc/rfc8259.html) · [`+json` soneki](https://www.rfc-editor.org/rfc/rfc6839.html#section-3.1)

### Multipart form yüklemeleri

1 MiB bütçe, ayırıcılar ve parça başlıkları dahil bütün gövdeye uygulanır. Bir form en fazla 128 parça taşıyabilir. Her parça başlık bloğunun sınırı 8 KiB'dır. Köprü ve adaptör `Content-Type` değerindeki sınırı OCIP oturumuna iletir. Sunucu başlangıç ve kapanış sınırını, CRLF ayırıcılarını ve her parçanın `Content-Disposition: form-data` alan adını doğrular. Aynı ada sahip birden fazla dosya özgün sırasıyla işlenir. [Form gövdesi sözleşmesi](https://www.rfc-editor.org/rfc/rfc7578.html) · [MIME sınır sözdizimi](https://www.rfc-editor.org/rfc/rfc2046.html#section-5.1.1)

`filename` içeren parçalar ve metin veya JSON olarak tanımlanmayan parçalar ham dosya gibi işlenir. UTF-8 düz metin ve JSON form alanlarında maskeleme yapılabilir. Dosya baytları, parça başlıkları ve sınırlar dönüşüm sırasında korunur ve istemci bunları özgün gövdeyle karşılaştırır. Referans eşleşme politikası bir dosya içinde eşleşme bulursa bütün formu bloklar.

Profil tek düzey, giriş ve çıkış ek metni içermeyen formları destekler. Parça başlıkları `Content-Disposition` ve isteğe bağlı `Content-Type` ile sınırlıdır. Dosya adı için `filename`, karakter kümesi için UTF-8 kullanılır. `_charset_` alanı varsa UTF-8 bildirmelidir. Bozuk veya desteklenmeyen yapıda gövde hedefe iletilmez.

### Ham dosya ve multipart streaming

Ham dosya ve multipart dosya bölümleri kademeli taranır. Dosya içindeki eşleşmeler akış parçası sınırını aşabilir. Multipart metin ve JSON alanları tek tek tutulur ve alan başına 64 KiB ile sınırlıdır. Tek düzey form, en fazla 128 parça ve parça başlığı başına 8 KiB kuralları geçerlidir. Referans sunucu ikili akışta standart profiller için en fazla 64 KiB gRPC parçası, 2 saniyelik boşta kalma sınırı ve toplam 30 saniyelik oturum bütçesi kullanır. Çıkış parçası boyutu istemcinin sunduğu pencereyle de sınırlıdır. Tamponlu ham dosya profili de en fazla 64 KiB giriş parçası kabul eder.

`Client::inspect_binary_streaming`, ikili çıktı parçalarını verilen yazıcıya aktarır. Multipart için `Client::inspect_multipart_streaming` de kullanılabilir. Çıktı, geçerli terminal karar ve gRPC `OK` birlikte alınana kadar geçicidir. Ağ geçidi adaptörleri bu çıktıyı geçici dosyada tutar, `ALLOW` veya multipart için `MODIFY` sonucundan sonra iletir. `BLOCK` ve hata durumunda dosyayı atar. `StreamingBlock.sent_output_bytes`, OCIP taşımasına teslim edilen geçici veriyi sayar.

Ham dosyanın özgün baytlarını saklayabilen istemci `StreamingOptions.retain_original` ile bunları kullanmayı önerebilir. Sunucu ham dosya profili için `StreamingLimits.original_on_allow` ile onaylarsa `OutputChunk` göndermez ve `ALLOW` durumunda `output_bytes=0` bildirir. Bu modda sunucu 256 KiB’a kadar giriş parçaları ve en fazla dört parça veya 1 MiB’lık giriş penceresi sunabilir. İstemci, kabul mesajındaki sınırlar içinde daha küçük parçalar gönderebilir. İstemci `ContentEnd`, terminal `ALLOW` ve gRPC `OK` doğrulandıktan sonra sakladığı özgün baytları iletebilir. Eski eşlerle, teklif onaylanmadığında standart çıktı akışı kullanılır.

### Tek çağrıda ham dosya denetimi

`InspectRetainedFile`, `identity` kodlamalı ve en fazla 256 KiB boyutlu ham dosya için isteğe bağlı bir unary RPC’dir. İstek, `BUFFERED` modunda ve streaming seçenekleri olmadan bir `SessionStart` ile dosyanın tam baytlarını taşır. Sunucu mTLS kimliğini, yön ve politika yetkisini, boyutu ve oturum kotasını uygular. Yanıt politika sürümüyle birlikte `ALLOW`, `BLOCK` veya `ERROR` taşır. İstemci, `ALLOW` ile gRPC `OK` birlikte doğrulandığında elindeki özgün gövdeyi iletebilir.

Referans sunucu bu RPC’yi ClamAV politikası için sunar. Rust SDK, eş açıkça `UNIMPLEMENTED` döndürdüğünde aynı özgün gövdeyi standart `Inspect` akışıyla denetletir. Tarama hatası, yetki reddi ve süre aşımı doğrudan çağırana döner. Envoy adaptörü, uzunluğu bilinen küçük ham dosyalar için bu çağrıyı seçer. Daha büyük ve uzunluğu bilinmeyen dosyalar ve diğer akış profilleri standart akış yolunu kullanır.

### Yerel ham dosya önizlemesi

`PreviewFile`, `identity` kodlamalı ham dosyanın en fazla 8 KiB’lık başlangıcını taşır. İstek, `BUFFERED` modunda bir `SessionStart`, önek ve öneğin dosyanın tamamını içerip içermediğini bildiren `end_of_body` alanından oluşur. Sunucu mTLS kimliğini, politika yetkisini, yönü, boyutu ve kotayı denetler.

- Kesin bir engelleme kuralı önekte eşleşirse sunucu erken `BLOCK` dönebilir. Önek gövdenin tamamını içerdiğinde `ALLOW` da dönebilir.
- Sunucu `ContinueInspection` isterse SDK, önek dahil tüm özgün baytları standart `Inspect` akışıyla gönderir. ClamAV politikasıyla eksik dosya her zaman bu yolu kullanır. Tam dosya önizlemesi ClamAV tarafından normal biçimde taranır.
- SDK, eksik bir önek için gelen `ALLOW` kararını reddeder. Eş `UNIMPLEMENTED` döndürürse tam gövdeyi standart akışla denetletir. Diğer hatalarda ağ geçidi onay alamaz.

Envoy adaptörünün `--file-preview` modu, uygun yükleme ve indirmelerde bu çağrıyı doğrudan OCIP bağlantısında kullanır. Sıkıştırılmış dosyalar ve multipart gövdeleri mevcut denetim yollarını kullanır. [Envoy pilotu](envoy-pilot.md#ham-dosya-streaming-rotaları)

### WebSocket denetim birimi

WebSocket ağ geçidi adaptörü, HTTP/1.1 Upgrade ile HTTP/2 ve HTTP/3 Extended CONNECT için aynı denetim sözleşmesini kullanır. Tam bir veri mesajı bir `BUFFERED Inspect` oturumunda taşınır. Bağlantı kurulumu, çerçeve sınırları, maskeleme ve Ping/Pong/Close ağ geçidinin WebSocket bağlantısına aittir. İstek ve yanıt yönleri sırasıyla istemciden ve origin’den gelen mesajlara uygulanır. Metin ve ikili veri için mevcut profil ve 1 MiB tamponlu gövde sınırı geçerlidir. [Envoy WebSocket pilotu](envoy-pilot.md#websocket-mesaj-denetimi)

## Buffered kararları

| Karar | İşlevi |
|---|---|
| `ALLOW` | İstemci orijinal gövdenin kullanılmasına izin verir. |
| `BLOCK` | İstemci gövdenin hedefe iletilmesini engeller. |
| `MODIFY` | İstemci tam ve doğrulanmış değiştirilmiş gövdeyi kullanır. |

İstemci, başarılı gRPC kapanışını ve geçerli terminal kararı birlikte doğrulayana kadar orijinal ya da dönüştürülmüş gövdeyi hedefe iletmeyi yetkilendiremez.

Referans maskeleme politikası, girdi tamamlandıktan sonra eşleşmeleri soldan sağa seçer. İlk eşleşme seçildikten sonra arama o eşleşmenin sonundan devam eder. Böylece çakışan adaylarda en soldaki eşleşme kullanılır. Birleşik çıktı orijinal ile aynıysa karar `ALLOW` olur. Değişen çıktı, boş olsa bile, `MODIFY` ve bayt cinsinden çıktı boyutuyla döner. [Referans denetim kodu](../crates/ocip-core/src/inspection.rs)

## Buffered oturum durumları

Durumlar her tarafın RPC'yi kendi gözlemlerine göre nasıl ilerlettiğini tanımlar. Örneğin sunucu sonucu göndermeyi tamamlamışken istemci hâlâ gRPC durumunu bekliyor olabilir.

| Durum | Anlamı |
|---|---|
| `OPENING` | Başlangıç ve kabul aşaması. |
| `ACTIVE` | Kabul alındı. İstemci içerik parçalarını gönderebilir. |
| `INPUT_ENDED` | `ContentEnd` işlendi. Sunucu sonucu hazırlıyor. |
| `OUTPUT` | Doğrulanmış dönüştürülmüş gövde aktarılıyor. |
| `AWAITING_STATUS` | İstemci `SessionComplete` aldı ve son gRPC durumunu bekliyor. |
| `COMPLETED` | Uygulama sonucu sonlandırıldı. `ERROR` da bir uygulama sonucu olabilir. |
| `ABORTED` | İptal sonlandırmayı kazandı. |
| `FAILED` | Kurulum, protokol veya taşıma hatası oturumu sonlandırdı. |

### Mesaj sırası

| Gönderen ve mesaj | Geçerli aşama | Geçiş ve kurallar |
|---|---|---|
| İstemci · `SessionStart` | `OPENING` | RPC'nin ilk uygulama mesajıdır ve bir kez gönderilir. Parametreler geçerliyse sunucu kabul gönderebilir. |
| Sunucu · `SessionAccepted` | `OPENING` | Geçerli ve yetkili başlangıca karşılık bir kez gönderilir. Etkin mod `BUFFERED`, etkin limitler ve politika sürümü bildirilir. Sunucu kabulü gönderdiğinde, istemci aldığında `ACTIVE` olur. |
| İstemci · `ContentChunk` | `ACTIVE` | Parça en az bir bayt taşır ve aşağıdaki sıra, ofset ve limit kurallarına uyar. Durum değişmez. |
| İstemci · `ContentEnd` | `ACTIVE` | Girişi bir kez kapatır. Her taraf bu mesajı işlediğinde `INPUT_ENDED` olur. Öncesinde sıfır parça varsa gövde boştur. |
| Sunucu · `OutputChunk` | `INPUT_ENDED`, `OUTPUT` | Yalnızca `MODIFY` için gönderilir. İlk parça `OUTPUT` durumuna geçirir. |
| Sunucu · `SessionComplete` | `ACTIVE`, `INPUT_ENDED`, `OUTPUT` | Tek terminal mesajdır. `ACTIVE` durumunda yalnızca erken `BLOCK` veya `ERROR` geçerlidir. `OUTPUT` durumunda yalnızca `MODIFY` geçerlidir. İstemci mesajı doğruladıktan sonra `AWAITING_STATUS` durumuna geçer. |
| İstemci · `SessionAbort` | Başlangıç gönderildikten sonra, gönderim yönü açıkken ve istemci terminal mesajı almadan önce | İptal isteğidir. Sunucu isteği terminal sonucu kesinleştirmeden işlerse oturumu `ABORTED` olarak kapatır. |

`ALLOW` ve `MODIFY` için sunucu `ContentEnd` almış olmalıdır. `ALLOW`, `BLOCK` ve `ERROR` çıktı parçası taşımaz. Sıfır baytlık bir dönüşüm, çıktı parçası olmadan `MODIFY` olarak tamamlanır. Erken `BLOCK` ancak yetkili politika, kalan baytlardan bağımsız kesin bir engelleme kararı verebiliyorsa kullanılabilir. Buffered profilde karar `SessionComplete` ile taşınır.

### Parça sırası ve bütünlük

- İlk giriş parçasının sıra numarası ve bayt ofseti sıfırdır. Her sonraki parçada sıra numarası bir artar, ofset önceki parçanın sonunu gösterir. Hesap taşması, boş parça, atlama, tekrar ve örtüşme protokol ihlalidir.
- Çıktı sıra numarası sıfırdan başlar ve her parçada bir artar. Çıktı parçaları en az bir bayt taşır. Sunucu ilk parçayı göndermeden önce tam dönüşümü ve çıktı limitini doğrular. Çıktı gönderilmeye başladıktan sonra işleme tamamlanamazsa sunucu RPC'yi başarısız gRPC durumuyla kapatır.
- `MODIFY` terminal sonucu, dönüştürülmüş gövdenin toplam bayt sayısını taşır. İstemci parçaların sırasını, toplam uzunluğunu, çıktı limitini ve birleştirilmiş UTF-8 gövdeyi doğrular. Geçersiz çıktı atılır. `ALLOW` durumunda istemci orijinal gövdeyi kullanır.

### Kapanış, iptal ve yarışlar

| Olay | Sunucu davranışı | İstemci davranışı |
|---|---|---|
| `ContentEnd` sonrası istemci gönderim yönünü kapatır | İşlem ve dönüş akışı devam eder. | Yanıtı okumaya devam eder. Sonraki iptal gerekirse RPC iptalini kullanır. |
| `ContentEnd` öncesi yarı kapanış | Terminal sonuç henüz kesinleşmemişse eksik giriş nedeniyle başarısız gRPC durumuyla kapatır. | Erken terminal sonuç almadıkça gönderim yönünü açık tutar. |
| Erken `BLOCK` veya `ERROR` ile yoldaki giriş parçaları karşılaşır | Terminal sonucu kesinleştirdikten sonra kalan giriş parçalarını işlemez. | Terminal mesajı alınca yeni içerik göndermeyi durdurur. Gönderim yönünü kapatır ve son gRPC durumunu okur. |
| İptal, sunucu terminal sonucu kesinleştirmeden işlenir | İşi ve çıktı üretimini durdurur, kaynakları serbest bırakır, terminal mesaj göndermeden RPC'yi iptal durumuyla kapatır. | Yerel iptalde gövdeyi ve bekleyen çıktıyı atar. Uygulama mesajıyla iptalde gönderim yönünü kapatır ve kapanışı okur. |
| İptal, sunucu terminal sonucu kesinleştirdikten sonra ulaşır | Kesinleşmiş kararı değiştirmez. Taşıma kapanmışsa sonucu teslim edemeyebilir. | Yerel iptal önce kesinleşmişse sonradan gelen sonucu uygulamaz. |
| Geçerli `SessionComplete` ve gRPC `OK` | Başka uygulama mesajı göndermez. | `COMPLETED` olur. Sonucu en fazla bir kez çağırana bildirir. |
| Terminal mesaj eksik, yinelenmiş veya geçersiz ya da son gRPC durumu başarısız | İkinci bir terminal uygulama mesajı üretmez. | Yerel iptal kesinleşmediyse aşağıdaki hata tablosunu uygular. Alınan dönüşümü atar. |

Sunucu için kesinleşme noktası, tek oturum yöneticisinin terminal mesajı üretecek sonuca geçmesidir. İstemci için kesinleşme noktası, geçerli terminal mesajı ve gRPC `OK` durumunu birlikte kabul etmesidir. İstemci yerel iptal ile sonuç kabulünü tek bir sıra içinde işler. İlk kesinleşen olay sonucu belirler.

Kabul öncesinde içerik, bitiş veya çıktı gönderimi ve terminal sonrasındaki ek sunucu mesajları protokol ihlalidir. Taraflar her yöndeki mesajları sırayla doğrular ve ilk ihlalde oturumu sonlandırır. [Hata ve karar eşlemesi](#hata-ve-karar-eşlemesi)

### Örnek oturumlar

| Senaryo | Mesaj sırası ve sonuç |
|---|---|
| Boş gövde | `SessionStart → SessionAccepted → ContentEnd → SessionComplete(ALLOW) → gRPC OK`. İstemci boş gövdeyi kullanır. |
| Dönüşüm | İstemci, kabulden sonra `(sıra=0, ofset=0, veri=ab)` ve `(sıra=1, ofset=2, veri=c)` gönderir. `ContentEnd` sonrasında sunucu `OutputChunk(sıra=0, veri=X)` ve `SessionComplete(MODIFY, çıktı boyutu=1)` gönderir. İstemci gRPC `OK` sonrasında `X` gövdesini kullanır. |
| Erken engelleme | `SessionStart → SessionAccepted → SessionComplete(BLOCK) → gRPC OK`. İstemci terminal mesajı görünce giriş göndermeyi durdurur. |
| Eksik `ContentEnd` | İstemci kabulden sonra gönderim yönünü kapatır. Sunucu henüz bir terminal sonuç kesinleştirmediyse RPC başarısız olur. |
| Son durum kaybı | İstemci geçerli `SessionComplete(MODIFY)` alır, ardından RPC bağlantı hatasıyla kapanır. İstemci bekleyen çıktıyı atar. |

## Hata ve karar eşlemesi

Bir uygulama sonucu, geçerli `SessionComplete` ve gRPC `OK` ile kabul edilir. Terminal `ERROR`, denetimin tamamlanamadığını bildiren uygulama sonucudur. Kurulum reddi, protokol ihlali, RPC süresi aşımı ve taşıma hataları başarısız gRPC durumuyla kapanır. Sunucu terminal bir sonuç kesinleştirdikten sonra ikinci bir uygulama sonucu üretmez. [gRPC durum kodları](https://grpc.io/docs/guides/status-codes/)

`ERROR` sonucu zorunlu bir makinece okunabilir neden taşır. Sunucunun ürettiği gRPC hatalarında neden, iletilebildiği durumlarda `ocip-error-reason` trailing metadata alanında yer alır. gRPC durum açıklaması ve neden alanı yalnızca sabit, hassas veri içermeyen değerler taşır. SDK, beklenen kümeye girmeyen veya durumla uyuşmayan nedenleri politika açısından sınıflandırılmamış hata olarak döner. Taşıma katmanı sunucuya ulaşmadan veya hata metadata'sı iletilmeden kapanabilir.

| Durum | Sunucu veya taşıma sonucu | SDK sonucu | Adaptör davranışı |
|---|---|---|---|
| Geçerli denetim kararı | `SessionComplete(ALLOW/BLOCK/MODIFY)` ve gRPC `OK` | Doğrulanmış karar | Orijinal gövdeyi kullanır, iletimi engeller veya doğrulanmış dönüşümü kullanır. |
| Kimlik doğrulama veya yetki hatası | TLS el sıkışması reddedilir. RPC seviyesinde kimlik hatası `UNAUTHENTICATED`, politika veya tenant yetki hatası `PERMISSION_DENIED`. | Kimlik/yetki hatası veya bağlantı kurulamadı | İletimi engeller. |
| Geçersiz başlangıç, mesaj, parça sırası veya eksik `ContentEnd` | `INVALID_ARGUMENT` ve `PROTOCOL_VIOLATION` | Protokol hatası | Gövdeyi atar. |
| Desteklenmeyen mod, içerik türü, charset veya kodlama | Kabulden önce `FAILED_PRECONDITION` ve `UNSUPPORTED_PROFILE` | Desteklenmeyen profil | Gövdeyi atar. |
| Geçersiz UTF-8 gövde | `SessionComplete(ERROR, INVALID_CONTENT)` ve gRPC `OK` | İçerik doğrulama hatası | Gövdeyi atar. |
| Girdi veya çıktı boyut limiti aşıldı | `RESOURCE_EXHAUSTED` ve `SIZE_LIMIT` | Boyut sınırı hatası | Gövdeyi atar. |
| Tenant oturum kotası doldu | `RESOURCE_EXHAUSTED` ve `TENANT_QUOTA` | Kota hatası | Gövdeyi atar. |
| Global kapasite doldu | `RESOURCE_EXHAUSTED`. Sunucu `SERVER_OVERLOADED` nedenini yalnızca başlangıç, kimlik ve politika yetkisi doğrulandıktan sonra, kabulden önce döner. | Kapasite hatası | Varsayılan olarak gövdeyi atar. Doğrulanmış nedenle açıkça izin verilen rotada fail-open değerlendirilebilir. |
| Dedektör geçici olarak kullanılamıyor ya da kendi süre bütçesini aştı | Kabulden sonra, çıktı başlamadan `SessionComplete(ERROR, ENGINE_UNAVAILABLE)` veya `SessionComplete(ERROR, ENGINE_TIMEOUT)` ve gRPC `OK` | Denetim altyapısı hatası | Varsayılan olarak gövdeyi atar. Açıkça izin verilen rotada fail-open değerlendirilebilir. |
| İşleme veya dönüşüm iç hatası | Çıktı başlamadan `SessionComplete(ERROR, INTERNAL_PROCESSING)` ve gRPC `OK`. Sonrasında `INTERNAL` ve `INTERNAL_PROCESSING`. | İç işlem hatası, bekleyen çıktı atılır | Gövdeyi atar. |
| Oturumun toplam süresi veya boşta kalma süresi aşıldı | Sunucu `DEADLINE_EXCEEDED` ile kapatır ve mümkünse `SESSION_DEADLINE` veya `SESSION_IDLE_TIMEOUT` bildirir. İstemci tarafındaki RPC süresi de dolabilir. | Süre aşımı, doğrulanmış karar yok | Gövdeyi atar. |
| İptal kesinleşti | Sunucu, iptal durumunu iletebiliyorsa `CANCELLED` ve `SESSION_CANCELLED` döner. | Yerel iptal önce kesinleştiyse iptal sonucu. Aksi halde SDK'nın gönderdiği `SessionAbort` için gelen `CANCELLED` iptal sayılır. | Gövdeyi ve bekleyen çıktıyı atar. |
| Başarılı gRPC kapanışında terminal yok, terminal geçersiz veya terminalden sonra ek mesaj var | Geçersiz sunucu akışı | Protokol hatası. Bekleyen çıktı atılır. | Gövdeyi atar. |
| Terminal mesajdan sonra gRPC başarısız | Örneğin ağ kopması veya deadline | Belirsiz oturum sonucu. Alınan uygulama kararı uygulanmaz. | Orijinal ve dönüştürülmüş gövdeyi atar. |
| Terminalden önce taşıma kopması veya sınıflandırılmamış kapanış | Örneğin `UNAVAILABLE`, `UNKNOWN` veya yerel bağlantı hatası | Belirsiz oturum sonucu. SDK gRPC durumunu tanı için korur. | Gövdeyi atar. |

Başarısız gRPC durumunda terminal karar görülmüşse SDK, yerel iptal daha önce kesinleşmediği sürece sonucu belirsiz olarak sınıflandırır. Bu kural, durum kodu başka bir satırla eşleşse bile geçerlidir. Geçersiz çıktı veya mesaj sırası tespit edildiğinde SDK akışı sonlandırır ve protokol hatasını korur. Adaptör, uygulama katmanında gövde iletimini durdurur. HTTP yanıt başlıkları zaten iletilmişse uygulanabilen sonlandırma davranışı adaptörün uyumluluk matrisinde belirtilir.

### Fail-open koşulları

Referans profil fail-closed çalışır. Fail-open ayrı bir adaptör kararıdır ve denetim sonucu olarak `ALLOW` kaydedilmez. Bypass için aşağıdaki koşulların tamamı sağlanır.

1. Rota, ilgili hata nedenini açıkça izin listesine almıştır.
2. SDK, doğrulanmış OCIP eşinden `SERVER_OVERLOADED` ile birlikte `RESOURCE_EXHAUSTED` veya `ENGINE_UNAVAILABLE` ya da `ENGINE_TIMEOUT` ile birlikte geçerli terminal `ERROR` ve gRPC `OK` almıştır. `SERVER_OVERLOADED` yalnızca kabulden önce geçerlidir.
3. Adaptörde orijinal gövdenin tamamı vardır. Orijinal ya da dönüştürülmüş hiçbir gövde baytı hedefe iletilmemiştir ve istemci iptal etmemiştir.

Adaptör koşulları sağladığında orijinal gövdeyi iletir ve bypass'ı hata nedeniyle birlikte denetim kaydına yazar. Genel gRPC kodu tek başına bypass yetkisi vermez. Kimlik ve yetki hataları, kota, boyut, içerik ve protokol hataları, açık `BLOCK` ve belirsiz sonuç fail-closed kalır.

### Yeniden deneme sınırı

MVP SDK'sı ve adaptör `Inspect` için bir çağrı başlatır. Otomatik retry, hedging ve bekleyen mesajların başka bir RPC'ye aktarılması devre dışıdır. Dış istemciler kullandıkları gRPC uygulamasındaki otomatik ve şeffaf retry ayarlarını da kapatır. Bağlantının sonraki çağrı için yeniden kurulması mevcut oturumu sürdürmez. Çağıran daha sonra bilinçli olarak tekrar denetim başlatırsa yeni RPC ve yeni oturum kimliği kullanır. Oturum kimliği gözlem ve audit korelasyonu sağlar, idempotency anahtarı olarak kullanılmaz. [gRPC yeniden deneme yapılandırması](https://grpc.io/docs/guides/retry/)

## Gözlem modu

`OBSERVE` açıkça seçilir ve `SessionAccepted` ile aynı modda kabul edilir. mTLS, politika yetkisi, giriş boyutu, sıra/ofset, `ContentEnd` ve süre koşulları buffered girişle aynıdır. Sunucu kabulde çıktı sınırını sıfır bildirir.

Başarılı terminalde `action=ALLOW` gözlem işleminin tamamlandığını, `observed_action` ise politikanın vereceği `ALLOW`, `BLOCK` veya `MODIFY` kararını bildirir. Hatalı denetimde `action=ERROR` ve hata nedeni bulunur. Gözlem oturumu gövde, çıktı sayacı veya streaming blok kanıtı taşımaz. SDK etkin modu, terminal alanlarını ve son gRPC durumunu birlikte doğrular.

Uygulama kendi verisini ilerletirken tam örneği `Observer::try_sample` ile ekleyebilir. Rust SDK işçi başına en fazla 16 bekleyen örnek ve bir etkin RPC tutar. Kuyruk dolduğunda veya örnek 8 KiB'ı aştığında örnek düşürülür ve sayaç artırılır. RPC veya dedektör hataları ayrı sayılır. Gözlem kararı ve kuyruk sonucu, asıl içeriğin iletimini yönetmez. [Rust SDK](../crates/ocip-client/src/observe.rs)

## Güvenli streaming sözleşmesi

Referans sunucunun ilk streaming profili `identity` kodlamalı UTF-8 düz metni işler. `SessionStart.streaming` ile başlangıç çıktı kredisi ve isteğe bağlı buffered alternatifi bildirilir. `SessionAccepted.streaming` sunucu limitlerini taşır. Streaming seçildiğinde sunucu `OutputAck` alır ve `InputCredit` döner. Rust SDK'da `Client::inspect` buffered, `Client::inspect_streaming` streaming oturumu açar. Streaming çağrısı bir `AsyncRead` kaynağı ve bir `AsyncWrite` hedefi alır. Çıkış ACK'si hedef yazıcı tüm parçayı kabul ettikten sonra gönderilir. Sonuç, terminal mesaj ve gRPC kapanışı doğrulandığında döner. Hata sonucu, yazıcının kabul ettiği kümülatif bayt sayısını taşır. [Rust SDK](../crates/ocip-client/src/streaming.rs)

Referans sunucu `test-allow`, `test-mask` ve kısmi bloklamaya izin veren sentetik `test-stream-block` politikalarını streaming olarak çalıştırır. `test-block` için buffered alternatif açıkça istenirse buffered kabul ve erken blok döner. Sunucu, tek bekleyen 1 KiB giriş parçası için kredi ayırır ve o parçanın ürettiği çıktıyı teslim ettikten sonra yeni giriş kredisi verir. Çıkış kredisi 4–1024 bayttır. Oturum içi mod geçişi sonraki adımdadır. [Protobuf şeması](../proto/ocip/v1alpha1/inspection.proto) · [Referans akış döngüsü](../crates/ocip-server/src/streaming.rs)

Rust SDK'da `inspect_streaming_with_options`, `allow_buffered_fallback` seçeneğiyle ilk kabulde buffered modu seçmeye izin verir ve etkin modu döndürür. Varsayılan `inspect_streaming` çağrısı streaming ister. Buffered kabulde SDK girdiyi müzakere edilen sınır içinde tutar, `OutputAck` göndermez ve özgün ya da dönüştürülmüş gövdeyi ancak terminal mesajı ve başarılı gRPC kapanışı doğrulandığında yazar. Erken blok, gövde gönderimini durdurur ve çıktı üretmez.

### Mod müzakeresi ve buffered geçiş

| Durum | Kural |
|---|---|
| Düz metin politikası gövdenin tamamı için atomik engelleme istiyor veya sonlu pencere beyan edemiyor | Sunucu, istemci buffered alternatife açıkça izin vermişse `SessionAccepted` ile `BUFFERED` seçer. Diğer durumlarda `FAILED_PRECONDITION/UNSUPPORTED_PROFILE` döner. İstemci kabulden önce içerik göndermez. |
| Streaming destekleniyor | Kabul, etkin modu, pencere ve tampon sınırını, başlangıç çıktı kredisini ve oturum sırasında buffered geçişe izin verilip verilmediğini bildirir. |
| Başlangıçta streaming seçildi, işlem sırasında buffered geçiş gerekiyor | Sunucu ancak henüz hiçbir `OutputChunk` taşıma katmanına teslim edilmediyse, tüm önceki girdi iki tarafta da eldeyse ve buffered bütçe geçerliyse geçiş yapabilir. İstemci bu seçeneği kabul ettiğinde orijinal girdiyi ilk çıktı veya terminal karara kadar bütçe içinde tutar. |
| İlk çıktı teslim edildi veya geçiş koşulları sağlanmıyor | Sunucu streaming kurallarıyla devam eder ya da oturumu sonlandırır. Geçersiz içerik için mod değişikliği uygulanmaz. |

Oturum içi geçiş en fazla bir kez yapılır. Sunucu, buffered limitlerini içeren `ModeChanged(BUFFERED)` mesajını terminal mesaj veya çıktıdan önce gönderir. Girdi sıra numaraları, ofsetler ve `ContentEnd` geçerliliğini korur. Başlangıçta ayrılan ortak girdi sınırı iki modda da geçerlidir. İstemci geçişi okuduğunda buffered çıktı ve kapanış kurallarını uygular. Sunucu ilk çıktı mesajını taşıma katmanına teslim ettiğinde hedefe erişmiş olabileceğini varsayar.

### Güvenli önek

- Bir önek ancak aynı akışa eklenebilecek hiçbir geçerli devam, bu öneke ilişkin kararı veya dönüşümü değiştiremiyorsa yayımlanabilir. Bu garanti yalnızca önek yayınına izin veren politika için geçerlidir. Akışın sonundaki bir kural, henüz yayımlanmayan bölümü engelleyebilir.
- Dedektör ve dönüştürücü, işlenmiş bir girdi sınırının kesinleşmesi için gereken en fazla gelecek girdi baytını beyan eder. Sunucu, birleşik kural ve dönüşüm hattının üst sınırını doğrular. Ayrı bileşenlerin pencereleri tek başına birleşik hattın garantisi sayılmaz. Üst sınırı kanıtlanamayan politika buffered profiline alınır veya reddedilir.
- Yayımlama sınırı tamamlanmış bir UTF-8 karakterinden ve kesinleşmiş dönüşümden sonra gelir. Alınan parçanın sonundaki eksik UTF-8 dizisi ve ertelenmiş eşleşmeler, kesinleşene kadar tamponda kalır. `ContentEnd` bekleyen öneki kesinleştirmek için girişin sonu olarak değerlendirilir. Eksik veya geçersiz UTF-8 hata verir.
- Aynı girdi ve politika, parça sınırlarından bağımsız olarak aynı çıktı bayt dizisini üretir. Çözümlenmemiş girdi ve sıradaki dönüşüm çıktısı kendi bütçelerine tabidir. Tampon sınırı nedeniyle güvenli ilerleme mümkün değilse ve daha fazla girdi gerekliyse, sunucu sonsuza kadar beklemek yerine izinli buffered geçişi uygular veya oturumu sonlandırır.

### Çıktı kredisi

`OutputAck`, istemcinin kuyruktan çıkardığı **kesintisiz çıktı önekinin toplam bayt sayısını** bildirir. Bir parça, istemci onu hedefe iletim katmanına devrettiğinde ve yerel çıktı kuyruğundan çıkardığında krediye sayılır. Sonraki kuyruk da sınırlı olmalıdır. ACK, hedefin baytları aldığını veya tükettiğini kanıtlamaz. İptal ya da hata nedeniyle atılan parçalar krediye sayılmaz.

| Kural | Davranış |
|---|---|
| Başlangıç kredisi | İstemcinin sunduğu çıktı tamponundan ve sunucu sınırından büyük olamaz. İstemci, tek baytlık parçalarda bile bu kredinin tamamına yetecek mesaj kapasitesini ayırır. Etkin kredi `SessionAccepted` ile bildirilir. |
| Gönderim bütçesi | Bekleyen bayt, taşıma katmanına teslim edilen kümülatif çıktı eksi onaylanan kümülatif çıktıdır. Yeni parça bu farkı başlangıç kredisinin üzerine çıkaramaz. Sunucu hesap taşmasını kontrol eder. |
| ACK doğrulaması | ACK, teslim edilmiş bir çıktı parçasının sonuna karşılık gelir. Son kabul edilen değerle aynıysa yok sayılır. Daha küçük, gönderilmiş miktarı aşan veya parça ortasına düşen değer protokol ihlalidir. |
| Yavaş okuyucu | Kredi bitince yeni çıktı bekler. Sunucu ACK ve iptal okumaya devam eder. İstemci kontrol mesajlarına öncelik verir. |
| Terminal kontrolü | Terminal mesajlar ve iptal çıktı kredisi tüketmez. Sabit boyutlu kontrol mesajları için uygulama kuyruğunda ayrı yer ayrılır. Bu ayrım taşıma katmanındaki süre sınırlarını kaldırmaz. |

Sunucu, kullanılabilir krediye göre çıktı parçalarını UTF-8 sınırında böler. Başlangıç kredisi en az dört bayt olmalıdır. Kalan kredi sıradaki tamamlanmış karaktere yetmiyorsa sunucu ACK bekler. İstemci ve sunucu uygulama kuyruklarını mesaj sayısı ve bayt cinsinden sınırlar. Kredi, yerel bellek limitlerine ek bir akış kontrolüdür. [gRPC akış kontrolü](https://grpc.io/docs/guides/flow-control/)

Aynı gRPC yönünde girdi ve ACK taşındığı için sunucu, kredisi olan giriş parçalarını yer ayırarak kabul eder. Aksi halde dolu bir giriş kuyruğunun arkasında kalan ACK, çıkışı da kilitleyebilir. `SessionAccepted` başlangıç giriş kredilerini bayt ve parça sayısı olarak bildirir. İstemci her `ContentChunk` için iki krediden de düşer. Sunucu yer açtıkça `InputCredit` ile iade edilen kümülatif bayt ve parça sayılarını bildirir. İade sayaçları monoton ilerler ve gönderilen miktarları aşamaz. Giriş sınırı, güvenli yayın penceresinin çalışması için gereken girdi ve parça ilerlemesini karşılamalıdır. `ContentEnd`, ACK ve iptal giriş kredisi tüketmez. Buffered geçişinden sonra ortak toplam girdi limiti ve buffered tamponu geçerlidir.

### Kapanış ve kısmi iletim

1. Streaming istemcisi `ContentEnd` ile içerik gönderimini bitirir ve terminal mesajı alana kadar gönderim yönünü ACK ve iptal için açık tutar. İstemci terminal mesajdan önce yarı kapanırsa ve terminal sonuç henüz kesinleşmemişse sunucu protokol hatasıyla sonlandırır. Buffered moda geçiş bildirildiyse buffered yarı kapanış kuralları geçerlidir.
2. Başarılı streaming oturumunda sunucu tüm onaylı çıktıyı, değişmemiş baytlar dahil, `OutputChunk` üzerinden gönderir. Sonrasında `SessionComplete(ALLOW)` ya da `SessionComplete(MODIFY)` ve toplam çıktı bayt sayısı gelir. İstemci terminal ile gRPC durumunu denetler. Hedefe aktarılacak veri akış çıktısıdır. Sunucu son ACK'yi beklemeden terminal gönderir. Terminal kesinleştikten sonra ulaşan ACK sonucu değiştirmez.
3. Bir streaming `BLOCK` kararı geldiğinde sunucu henüz taşıma katmanına teslim edilmemiş çıktıyı atar. Terminal mesajdaki `streaming_block.sent_output_bytes`, sunucunun taşıma katmanına verdiği bayt sayısıdır. `streaming_block.partial_output_possible` bu sayı pozitifse true olur. SDK bu alanları ve son gRPC durumunu doğrular. SDK sonucundaki `output_bytes`, yerel yazıcının kabul ettiği ayrı sayacı gösterir. İstemci engelleme veya hata gördüğünde henüz devretmediği çıktıyı atar ve hedef akışını durdurur. Adaptör, bildiği iletilen bayt sayısı pozitifse sonucu **kısmi blok** olarak kaydeder. Kesin sayı bilinmiyorsa sonucu belirsiz olarak kaydeder. Önceden iletilen baytlar geri alınamaz.
4. İlk çıktıdan sonraki protokol hatası, kopma, süre aşımı veya iptal, buffered moda geçişi ve orijinal içeriğe bypass yapılmasını engeller. Sunucu, iletebiliyorsa ilgili gRPC durumuyla sonlandırır. Sunucu ve adaptör bildikleri gönderim, onay ve iletim sayaçlarını ayrı kaydeder. Kredi yokken geçerli bir terminal sonuç doğarsa kontrol mesajı kredi beklemeden işlenir.

### Faz 2 doğrulama senaryoları

| Senaryo | Beklenen davranış |
|---|---|
| Atomik blok isteyen politika ile streaming istenir | Girdi alınmadan buffered mod seçilir veya profil reddedilir. |
| UTF-8 karakteri ve eşleşme farklı parçalara bölünür | Geçerli çıktı ve dönüşüm kararı bütün bölme noktalarında aynıdır. |
| Kredi 4 bayt, ilk parça 4 bayt | İstemci ACK gönderene kadar sonraki çıktı bekler. Aynı ACK ikinci kez kredi sağlamaz. |
| Giriş kredisi doluyken çıkış ACK'si gelir | Sunucu ayrılmış yerle önceki parçaları okur, ACK'yi işleyebilir ve sınırlar içinde ilerler. |
| `ContentEnd` sonrasında kredi tükenir | Gönderim yönü açık kalır, geçerli ACK üretimi sürdürür ve sunucu son ACK'yi beklemeden tamamlar. |
| İlk çıktıdan önce veya sonra buffered geçiş gerekir | Önceki giriş ve bütçe koşulları sağlanırsa yalnızca ilk çıktıdan önce `ModeChanged` gönderilir. Sonraki hata, streaming sonlandırma kurallarını uygular. |
| İlk çıktıdan sonra politika bloklar | Sunucu bekleyen çıktıyı atar, istemci kalan akışı durdurur ve adaptör kendi gözlemine göre kısmi sonucu kaydeder. |
