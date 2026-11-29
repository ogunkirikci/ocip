# OCIP buffered MVP tehdit modeli

Bu belge, referans uygulamanın koruduğu varlıkları, güven sınırlarını ve kaynak limitlerini tanımlar. Korunan varlıklar orijinal ve dönüştürülmüş gövde, tenant politikaları, mTLS kimlik bilgileri, karar bütünlüğü ve denetim kayıtlarıdır. Karar ve hata davranışı protokol sözleşmesine tabidir. [Hata ve karar eşlemesi](protocol.md#hata-ve-karar-eşlemesi)

## Güven sınırları

| Sınır | Güven varsayımı ve kontrol |
|---|---|
| Uygulama ↔ adaptör | Gövde ve kaynak metadata'sı güvenilmeyen girdidir. Adaptör gövdeyi limit içinde tutar, yönü kendi işlem bağlamından belirler ve iletimden önce OCIP sonucunu doğrular. |
| SDK veya adaptör ↔ OCIP sunucusu | mTLS eşleri doğrular. Protobuf mesajları ve istenen politika, sertifika geçerli olsa bile doğrulanır. Sunucu tenant yetkisini içerik kabulünden önce denetler. |
| OCIP çekirdeği ↔ dedektör | MVP'de yalnızca sunucuyla dağıtılan referans dedektör çalışır. Çağrı süre ve işçi kotasına, dönüşüm sonucu çıktı boyutu ve içerik profili denetimine tabidir. Harici veya güvenilmeyen dedektör için ayrı süreç izolasyonu sonraki entegrasyonun tasarımına girer. |
| Veri yolu ↔ yapılandırma ve audit | Güven kökleri, politika eşlemeleri ve bypass izin listesi yalnızca yetkili operatör tarafından değiştirilir. Denetim kayıtları erişim kontrollü depoya yazılır. |
| Adaptör ↔ hedef | İçeriğin hedefe iletilmesi adaptörün kontrolündedir. Sunucu yalnızca denetim sonucunu gözlemler. Adaptör, kendi iletim sonucunu ayrı bir olay olarak kaydeder. |

Tam yetkili bir adaptörün ele geçirilmesi durumunda uygulama içeriğinin iletimini OCIP sunucusu tek başına kontrol edemez. Tenant başına ayrı istemci kimliği ve dar politika izinleri bu bileşenin sunucu üzerindeki yetkisini sınırlar.

## mTLS kimlik eşlemesi

1. SDK, yapılandırılmış sunucu güven kökü ve beklenen sunucu adıyla TLS eşini doğrular. Sunucu, yapılandırılmış istemci güven kökü altında doğrulanan istemci sertifikasını zorunlu kılar. Sertifika zinciri veya geçerlilik denetimi başarısızsa TLS bağlantısı reddedilir.
2. Referans uygulama kimlik olarak doğrulanmış uç sertifikasındaki tek URI SAN değerini kullanır. URI, yerel kayıt defterindeki değerle tam eşleşir. Eksik veya birden fazla URI SAN ile kayıtsız kimlik RPC seviyesinde `UNAUTHENTICATED` döner. [X.509 Subject Alternative Name](https://www.rfc-editor.org/rfc/rfc5280#section-4.2.1.6), [Tonic sunucu TLS ayarları](https://docs.rs/tonic/latest/tonic/transport/server/struct.ServerTlsConfig.html)
3. Sunucu kayıt defteri her kimliği tek bir tenant ve izinli politika kümesiyle eşler. `SessionStart` içindeki politika isteğinin tenant ve yön için yetkili olduğu doğrulanır. Bir adaptör birden fazla tenant'a hizmet veriyorsa her tenant için ayrı istemci kimliği ve bağlantı kullanır. HTTP başlıkları, gRPC metadata'sı ve oturum kimliği yetki kaynağı olarak kullanılmaz.
4. `SessionAccepted` öncesinde politika sürümü ve limitler oturuma sabitlenir. Geçerli kimliğin izinli olmayan politika istemesi `PERMISSION_DENIED` döner. İşleme ve dedektör çağrısı yalnızca yetkilendirilmiş, kota ayrılmış oturumlarda başlar.
5. Sertifika yenilemede yeni bağlantı yeni sertifikayla kurulur. İstemci kimliği iptal edildiğinde kayıt defteri eşlemesi kaldırılır ve ilgili bağlantılar kapatılır. Otomatik sertifika dağıtımı ve rotasyon provası public alpha operasyon işine dahildir. [Operasyon görevleri](tasks.md#faz-3--public-alpha)

Taşıma, doğrulanmış uç sertifikasındaki bütün URI SAN değerlerini `authenticate_verified_peer` işlevine verir. Kayıt defteri tek URI'nin tam eşleşmesini arar. Sonraki `authorize` çağrısı, istekteki politika referansı ve yönü bu kimliğin izinleriyle karşılaştırır. Dönen tenant, politika ve sürüm kayıt defterinden alınır. Oturum kotası bu tenant ile ayrılır. [Yetkilendirme çekirdeği](../crates/ocip-core/src/authorization.rs)

## Tehditler ve doğrulama

| Senaryo | Kontrol | Beklenen kanıt |
|---|---|---|
| Güvenilmeyen veya başka tenant adına işlem yapmak isteyen istemci | mTLS, sertifika kimliğinden tenant eşleme, politika izin listesi | Geçersiz sertifika ve yetkisiz politika denemelerinde sıfır dedektör çağrısı. |
| Eski veya yinelenen mesaj | Oturuma bağlı durum makinesi, sıkı sıra/ofset ve otomatik tekrarın kapalı olması | Yinelenen başlangıç, ofset veya bitiş yeni karar ya da çıktı üretmez. |
| Bozuk, büyük veya sıkıştırılmış girdi | Çerçeve ve gövde limitleri, MVP'de sıkıştırmanın kapalı olması, UTF-8 doğrulama | Limit üstü, desteklenmeyen kodlama ve bozuk UTF-8 belirlenmiş hata sınıfıyla sonlanır. |
| Yavaş istemci veya okuyucu | Sınırlı bağlantı, kuyruk, idle ve toplam süre | Kullanım yapılandırılmış sınırı aşmaz. İptal ve kapanıştan sonra yeniden oturum açılabilir. |
| Takılan dedektör veya geçersiz dönüşüm | Sınırlı iş havuzu, işbirlikçi süre/iptal kontrolü ve çıktı doğrulaması | Yavaş iş diğer işi sınırsız bekletmez. Başarısız dönüşüm hedefe bayt göndermez. |
| Hatalı adaptör veya yanlış fail-open ayarı | Tam terminal doğrulaması ve hata nedeni izin listesi | Erken blok, eksik terminal veya yetki hatasında hedefe sıfır gövde baytı iletilir. |
| Log ve trace üzerinden içerik sızıntısı | İzinli alan sözlüğü, sabit hata nedenleri ve tenant kapsamlı audit erişimi | Sentetik gövde ve hassas başlık işaretleri telemetride bulunmaz. |

## Limitler ve sentetik test profili

Bu sayılar uyumluluk testine aittir. Üretim değerleri dağıtım yapılandırmasından gelir. Bayt limitleri, aksi belirtilmedikçe gerçek bayt cinsindendir. Sayısal üst sınırlar dahildir.

| Limit | Test değeri | Birim ve uygulama noktası | Sınırdaki davranış |
|---|---:|---|---|
| Bağlantı sayısı | 8 | TCP bağlantısı, kabul katmanında el sıkışmasından önce | Dokuzuncu bağlantı kapatılır. OCIP hata ayrıntısı beklenmez. |
| Eşzamanlı RPC | 4 | RPC/bağlantı, HTTP/2 akış kabulünde | Ek akış taşıma katmanında açılmaz veya reddedilir. |
| TLS el sıkışma süresi | 500 | ms/bağlantı, TCP kabulünden itibaren | Süre dolunca bağlantı kapanır. |
| gRPC header listesi | 8.192 | bayt/RPC başlık bloğu, taşımanın açılmış başlık listesi muhasebesiyle | Taşıma katmanı reddeder. Uygulama düzeyi hata nedeni garanti edilmez. |
| gRPC mesajı | 2.048 | Protobuf yük baytı/mesaj, gRPC zarfı hariç, decode öncesi ve encode sırasında | Taşıma katmanı reddeder. SDK sınıflandırılamayan taşıma hatasında fail-closed kalır. |
| Başlangıç metadata'sı | 512 | bayt/oturum, `SessionStart` içindeki istemci kaynaklı string ve bytes değerlerinin UTF-8 veya ham bayt toplamı, oturum kabulünden önce | `RESOURCE_EXHAUSTED` ve `SIZE_LIMIT`. |
| İçerik parçası | 1.024 | yük baytı/parça, girişte birleştirmeden ve çıkışta kuyruktan önce | Girdi aşıldığında `RESOURCE_EXHAUSTED` ve `SIZE_LIMIT`. Sunucu çıkışı uygun boyutta böler, SDK uygunsuz parçayı protokol hatası sayar. |
| Toplam girdi | Buffered 1.048.576, multipart streaming 16.777.216, diğer profiller 8.192 | birleştirilmiş bayt/oturum, SDK ve sunucuda tamponu büyütmeden önce | `RESOURCE_EXHAUSTED` ve `SIZE_LIMIT` ya da SDK'nın eşdeğer yerel boyut hatası. |
| Toplam çıktı | Buffered 1.048.576, multipart streaming 16.777.216, düz metin streaming 8.192, observe 0 | dönüşüm baytı/oturum, ilk çıktı parçasından önce ve SDK'da birleştirme sırasında | Sunucu `RESOURCE_EXHAUSTED` ve `SIZE_LIMIT` döner. SDK fazla çıktıyı reddeder. |
| Bekleyen çıktı | 4.096 bayt ve 4 mesaj | uygulama çıkış kuyruğu/oturum, gönderimi bekleyen parça baytları ve mesaj sayısı birlikte ölçülür | Kuyruk dolunca üretici bekler. İptal veya deadline beklemeyi sonlandırır. |
| Tenant oturum kotası | 2 | kabul edilmiş eşzamanlı oturum/tenant, `SessionAccepted` öncesinde | `RESOURCE_EXHAUSTED` ve `TENANT_QUOTA`. |
| Global oturum kotası | 4 | kabul edilmiş eşzamanlı oturum/sunucu, `SessionAccepted` öncesinde | `RESOURCE_EXHAUSTED`. `SERVER_OVERLOADED` nedeni yalnızca yetkilendirilmiş başlangıç için kullanılır. |
| Dedektör işçi kotası | 2 | çalışan iş/sunucu, iş zamanlama öncesinde | Doluysa yeni dedektör işi kuyruklanmaz. Oturum `ERROR/ENGINE_UNAVAILABLE` ile sonlanır. |
| Gözlem kotası | 2 oturum/sunucu, 1 oturum/tenant, 1 işçi | `OBSERVE` için ayrı uygulama kabul ve işçi havuzu | Gözlem reddedilir veya hata bildirir. Buffered ve streaming oturum ve işçi kotaları ayrı uygulanır. |
| Gözlem kuyruk sınırı | 16 örnek ve 1 etkin RPC | Rust SDK gözlem işçisi, örnek başına en fazla 8.192 bayt | Yeni örnek beklemeden düşürülür ve SDK sayacı artar. |
| Dedektör süre bütçesi | 500 | ms/iş, çalışmaya başladığı andan itibaren | Çıktı başlamadan `ERROR/ENGINE_TIMEOUT`. İş gerçekten bitene kadar işçi kotası tutulur. |
| Idle timeout | 250 | ms/oturum, başlangıç bekleme, giriş veya çıkış aktarımında son geçerli ilerlemeden itibaren | `DEADLINE_EXCEEDED` ve `SESSION_IDLE_TIMEOUT`. Dedektör çalışma süresini kendi bütçesi ve toplam süre sınırlar. |
| Toplam oturum süresi | 2.000 | ms/RPC, sunucu RPC'yi kabul ettiğinden itibaren. İstemcinin daha kısa deadline'ı varsa erken olan geçerli. | `DEADLINE_EXCEEDED`. Sunucu kendi sınırına ulaştığında `SESSION_DEADLINE` bildirir. |

Girdi, çıktı ve kuyruk sayaçlarında taşma kontrolü yapılır. Dönüştürücü her ekleme öncesinde kalan çıktı bütçesini kontrol eder. Kota izinleri kapanışta, iptalde ve hata yollarında geri alınır. Kuyruk limiti uygulama tamponuna aittir. Taşımanın gönderim tamponları, dedektör çalışma alanı, SDK ve Envoy kopyaları ayrı muhasebeleştirilir. Faz 1'de eşzamanlı yük altında tepe RSS ölçülür.

Sınır testlerinde ilgili boyut limitinde ve bir bayt üstünde geçerli biçim kullanılır. Örneğin birden fazla 1.024 baytlık parça toplam girdi sınırını sınar. Kapasite testleri için sunucu en az üç ayrı sentetik tenant ile çalışır. Tenant testi aynı tenant'ın üçüncü oturumunu, global test üç tenant'a dağılmış beşinci yetkili oturumu dener. Her test diğer limitleri ihlal etmeden tek bir sınırı hedefler. Süre testleri belirlenebilir saat kullanan birim testleri ve ağ üzerinde toleranslı entegrasyon testleriyle doğrulanır.

Çekirdek, bayt sınırlarını `BufferedSession::with_limits` ile uygular. Sunucu TCP bağlantısına TLS el sıkışmasından önce izin ayırır. İzin, bağlantı kapanınca veya el sıkışması başarısız olunca geri verilir. Sunucu, yetkilendirme tamamlanınca oturum izni alır ve iptal ya da kopmada izni bırakır. Dedektör işi kendi iznini taşır ve iptal ya da süre aşımını çalışma sırasında kontrol eder. Girdi ve çıktı ilerlemesi idle sayacını yeniler. Dedektör çalışırken toplam deadline geçerli kalır. [Bağlantı sınırı](../crates/ocip-server/src/connection.rs), [Oturum ve işçi sınırları](../crates/ocip-core/src/resources.rs)

## Denetim kaydı veri sözlüğü

| Alan | Tip | Kaynak ve kullanım |
|---|---|---|
| `event_time` | UTC zaman damgası | Kaydı üreten sunucu veya adaptörün saati. |
| `event_type` | Enum | `SERVER_TERMINAL`, `ADAPTER_OUTCOME` veya `AUTH_REJECTED`. |
| `audit_id` | Opaque kimlik | Sunucunun kendi terminal kaydı için ürettiği referans. Adaptör doğrulanmış yanıttan aldıysa kayda ekler. |
| `session_ref` | Opaque kimlik | Protokolün doğruladığı oturum referansı. Başlangıç doğrulanmamışsa alan boş bırakılır. |
| `tenant_ref`, `principal_ref` | Opaque kimlik | Sunucu kayıt defterinden alınır. Yetkili audit erişimi kapsamında tutulur. |
| `policy_ref`, `policy_version` | Opaque kimlik ve sürüm | Yetkilendirilmiş ve oturuma sabitlenen politika. |
| `direction`, `mode` | Enum | Doğrulanmış etkin yön ve mod. |
| `terminal_action`, `grpc_status`, `reason_code` | Enum veya sabit kod | Gözlemlenen uygulama sonucu, gRPC durumu ve hata nedeni. Uygun olmayan alan boş bırakılır. |
| `input_bytes`, `output_bytes`, `forwarded_bytes` | Negatif olmayan bayt sayacı | İlk iki sayaç üreticinin kendi gözlemini taşır. `forwarded_bytes` yalnızca adaptörün doğrulayabildiği iletimi belirtir. Bilinmiyorsa boş bırakılır. |
| `elapsed_ms` | Negatif olmayan tam sayı | Kayıt üreticisinin monoton saatine göre işlem süresi. |
| `delivery_outcome` | Enum | Adaptör açısından `ORIGINAL`, `MODIFIED`, `BLOCKED`, `BYPASSED`, `FAILED` veya `CANCELLED`. |

Ham sertifika ve SAN, serbest metin hata verisi, gövde, eşleşme, içerik özeti, URL ve kullanıcı başlıkları audit, log ve trace alanlarına alınmaz. Opaque kimlikler ile serbest metin değerleri metrik etiketi olarak kullanılmaz. Sunucu ve adaptör kendi olaylarını kaydeder. Geçerli terminal mesaj alınamadığında adaptör yerel oturum referansıyla hata kaydı oluşturur. Audit deposuna erişim ve saklama süresi işletim yapılandırmasından gelir.
