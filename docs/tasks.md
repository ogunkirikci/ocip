# OCIP geliştirme görevleri

Görevler [Rust geliştirme planındaki](development-plan.md) fazlara göre sıralıdır. `P0` ilgili fazın çıkışını, `P1` planlanan sonraki teslimatı etkiler. Bağımlılık sütunundaki sayılar `OCIP-` ön ekini kullanır. Görev, belirtilen çıktı ve kabul kriteri doğrulandığında işaretlenir. ☐ işareti açık görevi, ☑ işareti doğrulanan görevi gösterir.

## Faz 0 · Protokol ve güvenlik

| Görev | Öncelik | Bağımlılık | Çıktı ve kabul kriteri |
|---|---|---|---|
| ☑ **OCIP-001** MVP kapsamı ve terminoloji | P0 | — | [`docs/protocol.md`](protocol.md) başlangıcı. Denetim birimi, oturum, yön, mod, istemci, adaptör ve hedef tanımlanır. Uygulanabilir mod/içerik matrisi yayımlanır. |
| ☑ **OCIP-002** Durum makinesi ve mesaj kuralları | P0 | 001 | [Protokol durum tablosu](protocol.md#buffered-oturum-durumları). Mesajın hangi tarafça hangi durumda gönderileceği, sıra/ofset, boş içerik, erken blok, `ContentEnd`, yarı kapanış, iptal ve terminal yarışları her iki taraf için tanımlanır. |
| ☑ **OCIP-003** Hata ve karar tablosu | P0 | 002 | [Karar ve gRPC durum eşlemesi](protocol.md#hata-ve-karar-eşlemesi). Terminal mesaj kaybı, terminalden sonra gRPC hatası, timeout, overload ve desteklenmeyen içerik için SDK, sunucu ve adaptör davranışı açıklanır. Fail-open izin verilen durumlar ve retry sınırı yazılır. |
| ☑ **OCIP-004** Tehdit modeli ve limitler | P0 | 001 | [Tehdit modeli](threat-model.md). Güven sınırları, mTLS kimlik eşlemesi, tenant yetkisi, tüm limitlerin birimi, uygulanma noktası ve ret davranışı belirtilir. Sentetik test profili ve audit veri sözlüğü eklenir. |
| ☑ **OCIP-005** Streaming tasarım sözleşmesi | P0 | 002, 003, 004 | [Streaming sözleşmesi](protocol.md#güvenli-streaming-sözleşmesi). Güvenli yayın ilkesi, sonlu dedektör penceresi, ilk çıktı öncesi fallback, çıktı kredisi ve kapanış kuralları yazılır. Atomik blok isteyen profilin streaming müzakeresinde nasıl ele alınacağı açıklanır. |
| ☑ **OCIP-006** ADR'ler ve başlangıç vektörleri | P0 | 003, 004, 005 | [Mimari karar kayıtları](adr/README.md) ve [uyumluluk vektörleri](../tests/conformance/v1alpha1/buffered.json). Kayıtlarda ADR-001 taşıma, ADR-002 Rust workspace, ADR-003 buffered profil, ADR-004 hata davranışı, ADR-005 adaptör sınırı ve ADR-006 güvenli yayın kararları. İzin, değişiklik, blok, geçersiz sıra ve transport kopması vektörleri beklenen çıktıyla yazılır. |

Faz 0 çıkışı için şema uygulayacak iki kişi, yalnızca protokol taslağı ve vektörlerden aynı mesaj sırasını ve sonucu çıkarabilmelidir.

## Faz 1 · Rust buffered MVP

| Görev | Öncelik | Bağımlılık | Çıktı ve kabul kriteri |
|---|---|---|---|
| ☐ **OCIP-007** Cargo workspace ve CI | P0 | 006 | Workspace, toolchain, lockfile ve şema araç zinciri. Temiz ortamda kilitli build ve test çalışır. CI format, Clippy ve test kontrollerini uygular. [Workspace yapılandırması](README.md#yerel-geliştirme-kontrolleri) hazır. Cargo kilidi üretildi. Apple Silicon macOS'ta kilitli build, Rustfmt, Clippy ve TCP portu gerektirmeyen testler geçti. Linux ARM64 konteynerinde TCP/mTLS dahil tam workspace test koşusu geçti. Barındırılan CI doğrulaması bekliyor. |
| ☐ **OCIP-008** Protobuf ve Rust kod üretimi | P0 | 006, 007 | `ocip.v1alpha1` şeması ve `ocip-proto`. `buf lint` ve kod üretimi geçer. İlk yayımlanan şema uyumluluk tabanı olarak etiketlenir. [Şema](../proto/ocip/v1alpha1/inspection.proto) yerel `protoc` ile derlendi. [Rust kod üretimi bağlandı](../crates/ocip-proto/build.rs). Buf build, Buf lint ve Cargo ile Rust kod üretimi doğrulandı. İlk uyumluluk tabanı bekliyor. |
| ☑ **OCIP-009** Oturum çekirdeği | P0 | 002, 007 | Saf Rust geçişleri, artan sıra/ofset ve checked aritmetik. Yanlış başlangıç, çift bitiş, boş giriş, erken blok ve iptal vektörleri geçer. [Durum makinesi](../crates/ocip-core/src/session.rs) ve [14 test](../crates/ocip-core/tests/buffered_session.rs) yazıldı. 14 test de macOS'ta geçti. |
| ☑ **OCIP-010** Sınırlar ve iş yaşam döngüsü | P0 | 004, 007, 009 | Bayt ve oturum bütçeleri, idle/total deadline, iptal, sınırlı CPU işleri ve kontrollü kapanış. Aşım kararlı biçimde reddedilir, iptal veya kopma testinde kaynaklar beklenen zamanda geri alınır. [Çekirdek kaynak denetimi](../crates/ocip-core/src/resources.rs) ve [istemci deadline testi](../crates/ocip-server/src/transport_tests.rs) hazır. Kaynak denetimi, süre sınırları ve TCP kopması sonrası kota geri kazanımı doğrulandı. |
| ☑ **OCIP-011** Buffered dedektör ve politika | P0 | 003, 009, 010 | Küçük dedektör arayüzü, sentetik desen ve UTF-8 maskeleme. Kararlar aynı içerik farklı chunk sınırlarında gönderildiğinde aynı kalır. Geçersiz kodlama ve çakışan eşleşmeler için beklenen davranış test edilir. [Denetim kodu](../crates/ocip-core/src/inspection.rs) ve [9 test](../crates/ocip-core/tests/inspection.rs) hazır. 9 test de macOS'ta geçti. |
| ☑ **OCIP-012** mTLS ve politika yetkisi | P0 | 004, 007, 008 | Sertifika doğrulama, doğrulanmış kimlikten tenant ve politika eşlemesi. Sertifikasız, güvenilmeyen ve başka tenant politikası isteyen bağlantı işlemeye ulaşmaz. [Yetkilendirme çekirdeği](../crates/ocip-core/src/authorization.rs) Tonic servisine bağlandı. Yetkilendirme ve bellek içi mTLS testleri geçti. TCP üzerinden sertifika ve tenant reddi senaryoları Linux ARM64'te geçti. |
| ☑ **OCIP-013** Tonic referans sunucusu | P0 | 008, 010, 011, 012 | `Inspect` servisi yapılandırılmış kabul, girdi, çıktı ve kapanış mesajları üretir. Protokol ihlali ve işleme hataları sözleşmedeki sonuçlarla eşleşir. [Yerel referans sunucu](../crates/ocip-server/src/lib.rs) eklendi. Sunucu macOS'ta derlendi. Bellek içi mTLS testleri geçti. TCP üzerinden referans ve uyumluluk senaryoları geçti. |
| ☑ **OCIP-014** Rust istemci SDK'sı | P0 | 003, 008, 013 | mTLS, oturum açma, girdi akışı, sonuç doğrulama ve iptal. Eksik veya bozuk sonuç çağırana hata verir, istemci otomatik replay yapmaz. [SDK](../crates/ocip-client/src/lib.rs) eklendi. SDK macOS'ta derlendi ve birim testleri geçti. TCP üzerinden referans sunucu ve SDK karar doğrulama testleri geçti. |
| ☑ **OCIP-015** CLI ve yerel örnek | P0 | 013, 014 | Sentetik girdiyle izin, blok ve maskeleme komutları. Örnek sertifikalar yerelde üretilir. Hata ile karar ayrı çıkış kodlarıyla raporlanır ve içerik yalnızca istenen çıktı kanalına yazılır. [CLI smoke testi](../examples/local/smoke.sh), Linux ARM64 konteynerinde üç kararı mTLS üzerinden doğruladı. |
| ☑ **OCIP-016** Buffered uyumluluk paketi | P0 | 006, 013, 014 | Durum, wire, mTLS, hata ve limit vektörleri. [Ağ testleri](../crates/ocip-server/tests/local_mtls.rs) altı sunucu ve sekiz istemci vektörünü, eksik `grpc-status` trailer'ını, timeout'u, TCP ve global kotayı, kopma sonrası kota geri kazanımını ve yavaş okuyucu altında tenant bağımsızlığını kapsar. [Bellek içi mTLS testleri](../crates/ocip-server/src/transport_tests.rs) TCP portu açmadan maskeleme ve istemci deadline davranışını sınar. Bellek içi testler ve Linux ARM64 konteynerindeki TCP/mTLS entegrasyon testlerinin tamamı geçti. |

Faz 1 çıkışında CI için asgari doğrulama `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings`, `cargo test --workspace --locked` ve `buf lint` komutlarıdır. Şema tabanı oluştuktan sonra `buf breaking` eklenir.

## Faz 1B · Envoy buffered pilotu

| Görev | Öncelik | Bağımlılık | Çıktı ve kabul kriteri |
|---|---|---|---|
| ☑ **OCIP-017** Envoy sürümü ve eşleme | P0 | 003, 014 | Sabit Envoy sürümü, `ext_proc` şemasını alma yöntemi ve istek/yanıt durum eşlemesi. Başlık, gövde, trailers, timeout ve bypass kapsamı uyumluluk matrisinde. [Sabit descriptor ve üretim adımları](envoy-pilot.md#descriptorı-yeniden-üretme) doğrulandı. Üretilen Rust istemci ve sunucu arasında çift yönlü RPC testi geçti. OCIP SDK ile adaptörün birlikte çalışması OCIP-018 kapsamında doğrulanır. |
| ☑ **OCIP-018** Buffered adaptör | P0 | 013, 014, 017 | `ocip-envoy`, her HTTP yönünü ayrı OCIP oturumuna eşler. Envoy v1.40.2 üzerinde izin, blok, gövde dönüşümü ve yeni `content-length` iki yönde doğrulandı. Yanıt bloğu HTTP 403 ile sıfır gövde baytı döndürdü. [Pilot doğrulaması](envoy-pilot.md#buffered-compose-pilotu) |
| ☐ **OCIP-019** Compose ve hata senaryoları | P0 | 016, 018 | [Compose örneği](../examples/envoy/compose.yaml) ve smoke testi hazır. Envoy v1.40.2 ve pilot Docker imajı, izole loopback ağında boş gövde, boyut sınırı, servis yokluğu, timeout ve iki yönde kopma senaryolarını geçti. Compose şeması doğrulandı. Bu oturumda Compose işlemi Docker soketine erişemediği için `compose up` doğrulaması bekliyor. |
| ☐ **OCIP-035** HTTP/2 buffered pilotu | P0 | 018, 019 | Aynı bağlantıdaki eşzamanlı akışlar ayrı OCIP oturumlarında kalır. `:authority`, gövde sonu ve trailer davranışı doğrulanır. Blok ve timeout sonrasında korunan gövdeden sıfır bayt iletilir. |

## Faz 2 · Güvenli streaming

| Görev | Öncelik | Bağımlılık | Çıktı ve kabul kriteri |
|---|---|---|---|
| ☐ **OCIP-020** Streaming yetenek müzakeresi | P0 | 005, 016 | [Protobuf ve referans sunucu](../crates/ocip-server/src/streaming.rs) başlangıç müzakeresini ve atomik blok politikasında açık buffered alternatifi uygular. [SDK](../crates/ocip-client/src/streaming.rs) ilk kabulde isteğe bağlı buffered seçimi destekler ve etkin modu döndürür. SDK–sunucu TCP/mTLS testi geçti. Oturum içi geçiş bekliyor. |
| ☑ **OCIP-021** Güvenli önek ve UTF-8 dönüşümü | P0 | 011, 020 | Sunucu, bellek içi mTLS testinde güvenli öneki akış sonundan önce gönderdi. SDK, geçerli UTF-8 çıktı parçalarını akış sırasında yazıcıya teslim ediyor ve bozuk parçayı reddediyor. SDK ve referans sunucu TCP/mTLS üzerinden doğrulandı. |
| ☐ **OCIP-022** Kredi ve kısmi sonuç | P0 | 010, 020 | Sunucu, bir giriş parçası için kredi ayırır ve `ContentEnd` sonrasında `OutputAck` kabul eder. SDK, yazıcı tüm parçayı kabul ettikten sonra ACK üretir. Streaming `BLOCK` sunucunun taşıma sayacını ve kısmi iletim işaretini taşır. SDK yerel yazıcı sayacını ayrı döndürür. Sıfır çıktılı blok ve kredi doluyken kısmi blok bellek içi mTLS ile doğrulandı. Daha geniş giriş penceresi ve adaptörün hedef iletim kaydı bekliyor. |
| ☑ **OCIP-023** Observe modu | P0 | 010, 020 | Sunucu varsayımsal kararı içerik çıktısı olmadan döndürür. [Rust SDK kuyruğu](../crates/ocip-client/src/observe.rs), düşen ve başarısız örnekleri ayrı sayar. [Envoy adaptörü](envoy-pilot.md#gözlem-adaptörü) iki yönde örnek toplar ve işleme yanıtı üretmez. Bellek içi sunucu, SDK ve adaptör testleri geçti. Linux ARM64 TCP/mTLS testi geçti. Envoy v1.40.2 HTTP smoke testi, gözlemci çalışırken ve durduktan sonra özgün gövdenin iletildiğini doğruladı. |
| ☐ **OCIP-024** Streaming regresyon paketi | P0 | 021, 022, 023 | Cross-chunk, terminal yarışları ve kaynak sınırları için ağ üzerinden testler. Atomik blok isteyen politikanın serbest bıraktığı bayt adedi sıfırdır. |
| ☐ **OCIP-025** Performans tabanı | P0 | 016, 019, 024 | Aynı sentetik içerik üzerinde buffered ve streaming p50/p95/p99, throughput, CPU, tepe RSS ve eşzamanlı oturum ölçümleri. Rapor, sürümleri ve komutları içerir. |

## Faz 3 · Public alpha

| Görev | Öncelik | Bağımlılık | Çıktı ve kabul kriteri |
|---|---|---|---|
| ☐ **OCIP-026** Fuzz ve özellik testleri | P0 | 016, 024 | Şema çözümleme, durum geçişi ve UTF-8 dönüştürücüsü için kısıtlı kaynakla fuzz çalıştırması. Çökme veya protokol ihlali bulguları yayın öncesi düzeltilir ve regresyon örneği olarak eklenir. |
| ☐ **OCIP-027** Operasyon ve veri sızıntısı testleri | P0 | 019, 024 | Metrics, trace ve audit alanları doğrulanır. Sentetik içerik işaretleri telemetride bulunmaz. Kontrollü kapanma, servis kopması ve mTLS sertifika yenileme prosedürü örnek ortamda sınanır. |
| ☐ **OCIP-028** Sürümleme ve dağıtım | P0 | 008, 025, 026, 027 | Lisans kararı, destek matrisi, güvenlik bildirim politikası ve alpha release adımları. Şema, referans sunucu, SDK, CLI örneği ve vektörler aynı sürüm üzerinden doğrulanır. |
| ☐ **OCIP-029** Harici uyumluluk provası | P0 | 016, 024, 028 | Temiz ortamda Rust SDK dışında bir istemci, yayımlanacak şemadan üretilir ve black-box uyumluluk paketini çalıştırır. Prova komutları ve sonuç belgelenir. |
| ☐ **OCIP-031** JSON ve SSE profilleri | P0 | 024, 035 | Buffered JSON ve dize değeri maskeleme doğrulandı. SSE olay sınırları, yeniden ayrıştırma ve hata politikası açık. [İçerik profilleri](protocol.md#mod-ve-içerik-desteği) |
| ☑ **OCIP-032** WebSocket adaptör pilotu | P0 | 024, 031, 035 | Envoy üzerinden HTTP/1.1 Upgrade ve HTTP/2 Extended CONNECT ile iki yönde mesaj denetimi, parçalama, akış kontrolü, Ping/Pong ve Close doğrulandı. Bloklanan mesajdan sıfır veri çerçevesi iletildi. [Pilot doğrulaması](envoy-pilot.md#websocket-mesaj-denetimi) |

## Faz 4 · Genişletme

| Görev | Öncelik | Bağımlılık | Çıktı ve kabul kriteri |
|---|---|---|---|
| ☑ **OCIP-036** ICAP davranış karşılaştırması | P1 | 016, 018 | Squid 7.8 üzerinden bağımsız ICAP test servisi ve OCIP köprüsü, düz metin, JSON, ham dosya ve multipart için iki yönde toplam 52 eşleşen HTTP sonucu verdi. Bu sonuçların 12’si 1 MiB üzerindeki multipart streaming vakasıdır. [Test matrisi](icap-bridge.md#davranış-eşdeğerliği) |
| ☑ **OCIP-030** ICAP uyumluluk köprüsü | P1 | 014, 036 | `ocip-icap`, 1 MiB'a kadar buffered düz metin, JSON, ham dosya ve multipart gövdeleri için REQMOD/RESPMOD, OPTIONS ve preview desteğini uygular. [Kurulum ve destek matrisi](icap-bridge.md) |
| ☐ **OCIP-033** Sıkıştırma ve tarama motorları | P1 | 029 | Dekode edilmiş boyut, işlem süresi ve işçi limitleri doğrulanır. Harici tarama işi durdurulduğunda veya koptuğunda kaynak ve hata davranışı test edilir. |
| ☐ **OCIP-037** gRPC uygulama mesajı adaptörü | P1 | 029, 035 | Mesaj bazında denetim, gRPC durum ve trailer eşlemesi, parçalanma ve kontrollü kapanış uyumluluk testlerinden geçer. |
| ☐ **OCIP-034** Üretim dayanıklılığı | P1 | 029 | Sürekli fuzz, uzun süreli yük, sertifika geçişi ve arıza testleri. SLO ve limit varsayımları ölçüm sonuçlarına göre operasyon kılavuzunda güncellenir. |
