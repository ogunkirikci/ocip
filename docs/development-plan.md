# OCIP Rust geliştirme planı

**Durum** Taslak v0.3

**Hedef** Ağ geçidi ile içerik denetim servisi arasındaki bağlantıda ICAP'in yerini alabilecek, dil ve üreticiden bağımsız bir protokol. Teslimat Rust referans sunucusu ve SDK, Envoy adaptörü ve üçüncü tarafların çalıştırabileceği uyumluluk testlerini kapsar.

OCIP, adaptörün erişebildiği uygulama içeriğini ve denetim kararını taşır. Trafiğin karşılanması, gerektiğinde TLS'nin sonlandırılması ve hedefe iletim ağ geçidinin sorumluluğundadır. Adaptör, uygulama mesajını OCIP oturumuna eşler ve kararı ağ geçidine aktarır. Algılama motoru, uygulamanın sunduğu dar bir arayüz üzerinden çağrılır.

## Teslimat kapsamı

| Teslimat | Kapsam |
|---|---|
| Buffered MVP | Tek gRPC akışında tek denetim birimi. UTF-8 düz metinde referans desen algılama ve maskeleme, `ALLOW`, `BLOCK`, `MODIFY`, mTLS, yetkilendirme, kaynak sınırları, CLI ve uyumluluk testleri. |
| HTTP adaptör pilotu | Envoy ile HTTP/1.1 ve HTTP/2 üzerinde buffered istek ve yanıt denetimi. Aynı bağlantıdaki HTTP/2 akışları bağımsız test edilir. |
| Public alpha | Buffered MVP, sınırlı güvenli streaming, gözlem modu, HTTP/2 ve WebSocket pilotları, JSON ve SSE profilleri, sürümlü protokol, uyumluluk paketi, performans ölçümleri ve tehdit modeli. |
| Alpha sonrası | ICAP köprüsü ve davranış karşılaştırması, sıkıştırılmış içerik, gRPC uygulama mesajı adaptörü, dosya ve harici tarama motoru entegrasyonları. |

Buffered profil, `identity` kodlamalı UTF-8 düz metni, JSON'u, ham dosya gövdelerini ve multipart formları 1 MiB'a kadar işler. Düz metin streaming ve observe için 8 KiB sınırı geçerlidir. Multipart streaming 16 MiB'a kadar çalışır ve gateway adaptörleri onaylanan çıktıyı geçici dosyadan iletir. Geçersiz veya desteklenmeyen içerik yapılandırılmış hata davranışını tetikler. `QUARANTINE`, diske taşma ve bağlantı sonrası oturum devamı sonraki protokol sürümlerinde değerlendirilecek.

## Rust mimarisi

| Bileşen | Sorumluluk |
|---|---|
| `proto/ocip/v1alpha1/` ve `crates/ocip-proto` | Dil bağımsız şema ve Protobuf'dan üretilen Rust tipleri. |
| `crates/ocip-core` | Oturum durum makinesi, limit muhasebesi, politika değerlendirme, dedektör ve dönüşüm sözleşmesi. HTTP ve gRPC tipleri taşıma katmanında kalır. |
| `crates/ocip-server` | Tonic servisi, mTLS, kimlik eşleme, kota, görev yaşam döngüsü ve yapılandırma. |
| `crates/ocip-client` | Oturum açma, içerik gönderimi, sonuç doğrulama, iptal ve hatanın çağırana iletilmesi. |
| `crates/ocip-cli` | Dosyadan veya standart girdiden test içeriği gönderme ve güvenli sonuç gösterimi. |
| `crates/ocip-envoy` | Envoy `ext_proc` gRPC servisi, HTTP eşleme ve OCIP istemcisi. |
| `crates/ocip-icap` | Yalnızca ICAP konuşan ağ geçitleri için `REQMOD` ve `RESPMOD` çağrılarını OCIP buffered oturumlarına eşleyen ayrı servis. |
| `tests/conformance/`, `examples/`, `docs/` | Dile bağımsız test vektörleri, entegrasyon örnekleri ve sürümlü belgeler. |

Cargo workspace ve `Cargo.lock` referans uygulamanın araç zincirini sabitler. Başlangıçta Rust stable kullanılır. Asgari desteklenen Rust sürümü ve uyumlu paket sürümleri ilk kurulum görevinde CI üzerinde doğrulanır. `tonic` ve `prost` taşıma ve mesaj tiplerini, `tonic-prost-build` kod üretimini, Tokio I/O görevlerini, `tokio-util::CancellationToken` işbirlikçi iptali, `rustls` TLS'i ve `tracing` yapılandırılmış telemetriyi sağlar. Buf şema lint ve uyumluluk kontrollerinde kullanılır. [Tonic kod üretimi](https://docs.rs/tonic-prost-build/latest/tonic_prost_build/), [Tokio iptal belirteci](https://docs.rs/tokio-util/latest/tokio_util/sync/struct.CancellationToken.html), [Tonic TLS yapılandırması](https://docs.rs/tonic/latest/tonic/transport/server/struct.ServerTlsConfig.html), [Buf uyumluluk kontrolü](https://buf.build/docs/breaking/usage/)

Her oturumun durumu tek bir görev tarafından yönetilir. Okuma ve yazma birbirini bloke etmeden ilerler. Kuyruklar hem mesaj sayısı hem bayt cinsinden sınırlanır. CPU ağırlıklı iş asenkron I/O görevinden ayrılır ve sınırlı bir iş havuzuna alınır. Bir timeout çalışmakta olan CPU işini kendiliğinden durdurmadığı için, işbirlikçi iptal kontrol noktaları ve işlem bütçesi uygulanır. İş sonlanana kadar işçi kotası tutulur. [gRPC akış kontrolü](https://grpc.io/docs/guides/flow-control/)

## Protokol ve hata sözleşmesi

Aşağıdaki kararlar `docs/protocol.md` için başlangıç önerileridir. Faz 0, durum ve mesaj tablosunu normatif hale getirir.

1. İstemci `SessionStart` gönderir ve `SessionAccepted` gelene kadar içerik göndermez. Kabul; etkin modu, limitleri, yetenekleri ve politika sürümünü bildirir. Sunucu, istemci kimliğini sertifikadan doğrular ve erişebileceği politikaları kendi eşlemesinden belirler.
2. `ContentChunk` sıra numarası ve bayt ofseti sıfırdan başlar ve boşluksuz ilerler. Boş içerik, chunk olmadan `ContentEnd` ile temsil edilir. `ContentEnd` giriş verisini bitirir. İstemci, streaming oturumunda çıktı kredisi veya iptal gönderebilmek için gRPC gönderim yönünü açık tutar. Buffered MVP'de `ContentEnd` sonrası yarı kapanış geçerlidir. `ContentEnd` öncesinde gRPC yarı kapanışı, sunucu önceden oturumu sonlandırmışsa bunun dışında, eksik giriş sayılır.
3. Buffered `ALLOW` sonucunda SDK tuttuğu orijinal içeriği, `MODIFY` sonucunda ise sırası ve tamamlanması doğrulanmış çıktıyı uygular. Sunucu buffered çıktıyı yalnızca tüm inceleme ve doğrulamadan sonra üretir. SDK ve adaptör, başarılı gRPC kapanışıyla birlikte geçerli terminal mesajı görmeden buffered içeriği dışarı iletmez. `BLOCK` çıktı üretmez ve erken verilirse istemci girdi göndermeyi bırakır.
4. `SessionComplete` tek terminal uygulama mesajıdır ve çıktıdan sonra gelir. Oturum içi işleme hatası için makinece okunabilir neden ve terminal `ERROR` tanımlanır. gRPC `OK` ile kapanıp terminal mesajı taşımayan akış protokol hatasıdır. Geçerli terminal mesajdan sonra taşıma başarısız olursa ve yerel iptal daha önce kesinleşmediyse sonuç belirsizdir. İptal, giriş sonlandıktan sonra da geçerlidir.
5. MVP'de her denetim için tek `Inspect` çağrısı başlatılır. Yeniden deneme, hata sınıflandırması ve denetim kimliği kuralları protokol taslağında tanımlanır. [Hata ve karar eşlemesi](protocol.md#hata-ve-karar-eşlemesi)
6. Referans profil fail-closed çalışır. Fail-open açıkça seçilmiş rotalarda ve izin verilen denetim altyapısı hatalarında uygulanabilir. Buffered adaptör ancak orijinal içeriğin tamamı elindeyse bypass yapabilir. Açık `BLOCK`, kimlik/yetki hatası veya akışta dönüşüm başladıktan sonraki hata orijinal içerikle bypass edilmez. Envoy'un hata ayarı OCIP politikasından daha geniş bypass açamaz.

## Güvenli streaming

Faz 2, bir önekin iletilmesine izin veren politikalarla başlar. Atomik blok isteyen düz metin politikası buffered modu seçer. Multipart streaming adaptörleri gövdeyi son karar doğrulanana kadar geçici dosyada tutar. Akışın devamındaki veri bir kararı değiştirebiliyorsa, dedektörün sonlu pencere sınırı ve dönüşümün commit sınırı doğrulanmadan önek salınmaz.

- Dedektör ve dönüştürücü, maksimum gelecek bayt bağımlılığını ve UTF-8 sınırı kurallarını bildirir. Sınırını beyan edemeyen bir kural streaming müzakeresinde reddedilir veya oturum başlamadan buffered moda alınır.
- İlk çıktıdan önce fallback, ancak tüm önceki giriş elde ve buffered limit içinde ise mümkündür. Sunucu ilk çıktı mesajını taşıma katmanına teslim ettiğinde, uygulama bu mesajın hedefe ulaşmış olabileceğini varsayar. İstemcinin iletim kaydı doğrulanamıyorsa sonuç ayrıca belirsiz olarak işaretlenir.
- `OutputAck` istemci tamponundan devredilen çıktı baytlarının kümülatif kredisini iade eder. Giriş kredisi, sunucunun giriş parçaları arkasında bekleyen ACK'ye ulaşabilmesini sağlar. [Streaming sözleşmesi](protocol.md#güvenli-streaming-sözleşmesi)
- Erken kapanma ve geç blok durumları, sunucudan çıkan, istemci tarafından onaylanan ve adaptörün ilettiği doğrulanabilen baytlar üzerinden raporlanır. `OBSERVE` içerik iletimini değiştirmez, kapasite aşımında denetim örneğini düşürür ve sayar.

## Güvenlik ve kaynak bütçesi

mTLS hem istemci hem sunucu kimliğini doğrular. Tenant eşlemesi ve politika yetkisi işlem başlamadan doğrulanır. Envoy üzerinden gelen kullanıcı başlıkları tenant kimliği olarak kabul edilmez. Adaptör kimliği ile tenant ve politika eşlemesi sunucu tarafından yönetilir.

Faz 0, çerçeve ve metadata boyutu, chunk, toplam girdi, toplam çıktı, pending çıktı, tenant ve global eşzamanlı oturum, işçi sayısı, idle timeout ve toplam süre limitlerinin birimlerini ve uygulama noktalarını belirler. Faz 1'de bir oturumun girdi ve çıktı tamponlarına ek olarak gRPC ve Envoy katmanlarındaki kopyalar bellek bütçesinde ölçülür. Üretim limitleri yük profiline göre yapılandırılır. Test profili, sınıra eşit ve sınırı bir birim aşan girdiler için tekrarlanabilir değerler içerir.

Telemetri yalnızca makinece okunabilir nedenler, sayaçlar, süreler ve erişim kontrollü audit kimlikleri taşır. Tehdit modeli kimlik eşlemesini, limitlerin uygulama noktalarını, sentetik test profilini ve audit alanlarını tanımlar. [Tehdit modeli ve kaynak sınırları](threat-model.md)

## Envoy entegrasyonu

Envoy `ExternalProcessor` servisine bağlanır. Rust adaptörü, uygun HTTP istek ve yanıt gövdelerini yön bilgisiyle ayrı OCIP oturumlarına eşler. Pilot, Envoy v1.40.2 ve `BUFFERED` modunda boş gövde, izin, blok, boyut değiştiren dönüşüm, limit aşımı, timeout ve kopma senaryolarını kapsar. [Envoy pilotu ve kabul matrisi](envoy-pilot.md)

## Uygulama taşıma profilleri

| Akış | Denetim birimi | Kabul kapsamı |
|---|---|---|
| HTTP/1.1 ve HTTP/2 | İstek ve yanıt gövdeleri ayrı birimler. | HTTP/2'de eşzamanlı akışların kimliği, sırası ve kararları korunur. Başlık ve trailer kuralları doğrulanır. Bloklanan buffered gövde iletilmez. |
| SSE | Sınırlandırılmış ve tamamlanmış olay. | Olay sınırı parça bölünmesinden bağımsızdır. Dönüşümden sonra akış ayrıştırılabilir. İptal ve yavaş okuyucu tampon bütçesini aşmaz. |
| WebSocket | Her yönde yeniden birleştirilmiş uygulama mesajı. | Parçalı metin veya JSON için izin, blok ve dönüşüm test edilir. HTTP/2 Extended CONNECT, kapatma ve kontrol mesajları ayrı doğrulanır. |
| gRPC | Tamamlanmış uygulama mesajı. | Mesaj sırası ve gRPC durum/trailer bilgisi korunur. Mesaj tipine göre dönüşüm doğrulanır. |

Adaptör, desteklediği mod ve içerik profillerini bildirir. Atomik blok gereken akış, ilgili denetim birimi tamamen doğrulanana kadar buffered tutulur. Streaming, politika güvenli önek yayımına izin verdiğinde kullanılır. OBSERVE modunda denetim kuyruğu sınırlandırılır ve içerik iletimi denetim sonucuna bağlı değildir.

## Fazlar ve çıkış kriterleri

| Faz | Teslimat | Çıkış kriteri |
|---|---|---|
| 0 · Protokol ve güvenlik | Normatif taslak, tehdit modeli, ADR'ler ve ilk test vektörleri. | Mesajların geçerli durumları, terminal sonuçlar, adapter failure davranışı ve güvenli yayın koşulları test edilebilir. |
| 1 · Rust buffered MVP | Cargo workspace, şema, sunucu, SDK, CLI, mTLS ve test paketi. | CLI ile üç karar doğrulanır. Yetki hatası, sınır aşımı, iptal ve hatalı sıralama kontrollü şekilde sonlanır. |
| 1B · HTTP adaptör pilotu | Buffered HTTP adaptörü, Compose örneği ve HTTP/2 doğrulaması. | İstek ve yanıtta blok, dönüşüm, timeout ve HTTP/2 akış bağımsızlığı uçtan uca doğrulanır. |
| 2 · Güvenli akış | Kısıtlı streaming, çıktı kredisi, kısmi iletim ve observe. | Aynı içerik farklı chunk bölünmelerinde aynı geçerli çıktıyı üretir. Yavaş okuyucu testi tampon bütçesini aşmaz. |
| 3 · Public alpha | Sürümlü şema, dağıtılabilir bileşenler, test paketi ve operasyon belgeleri. | Harici istemci uyumluluk paketini çalıştırabilir. HTTP/2 ve WebSocket senaryoları referans uygulamayla uçtan uca doğrulanır. Yayın kontrol listesi ve performans raporu tamamlanır. |
| 4 · Genişletme | ICAP geçiş doğrulaması ve köprüsü, içerik biçimleri, ek adaptörler ve operasyonel iyileştirmeler. | Her ek yetenek kapsam ve uyumluluk matrisine ancak kendi testlerini geçtiğinde girer. |

İlk kritik yol, protokol sözleşmesinden buffered sunucu ve SDK'ya, oradan Envoy pilotuna ve public alpha uyumluluk paketine gider. Streaming çekirdeği ve HTTP/2 doğrulaması paralel ilerleyebilir. Alpha kapsamındaki streaming desteği, Faz 2 güvenlik ve kaynak testlerinin geçmesine bağlıdır. Fazlar çıkış kriterleriyle ilerler. Takvim, ekip kapasitesi ve pilot sonuçlarıyla planlanır.

## Test ve public alpha kabulü

| Test alanı | Kabul kriteri |
|---|---|
| Durum makinesi | Geçerli ve geçersiz mesaj sıraları, erken blok, iki yönlü iptal ve kapanış yarışları deterministik. Tek terminal sonuç ve terminal sonrasında sıfır çıktı. |
| Uyumluluk | Harici istemci ve sunucular için makinece okunabilir vektörler ile gRPC üzerinden black-box testler. Şema ve test vektörleri aynı sürümü taşır. |
| Kaynaklar | Kota dolduğunda ve yavaş istemci altında sınırlı kuyruk, tutarlı hata nedeni ve iptal sonrası izinlerin geri kazanılması. |
| Güvenlik | Geçersiz sertifika, yanlış tenant ve yasak politika içerik işlenmeden reddedilir. Sentetik işaretler telemetride görünmez. |
| Streaming | Desen ve UTF-8 karakter sınırındaki bütün bölme noktaları test edilir. Kredi tükendiğinde çıktı durur ve terminal durum tek kalır. |
| Performans | Sentetik iş yükü ve yeniden üretim komutlarıyla p50/p95/p99, throughput, CPU, tepe RSS ve eşzamanlı oturum sayısı yayımlanır. Donanım ve limitler raporda belirtilir. SLO'lar ölçümle belirlenir. |

Public alpha sürümü; lisanslı protokol şeması ve dokümantasyon, CI'da doğrulanmış Rust bileşenleri, mTLS örneği, Envoy destek matrisi, performans raporu, güvenlik bildirim kanalı ve çalıştırılabilir uyumluluk paketi içerir. [Görev listesi](tasks.md)
