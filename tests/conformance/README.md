# OCIP uyumluluk vektörleri

[v1alpha1 buffered vektörleri](v1alpha1/buffered.json), protokolün gözlemlenebilir olaylarını ve çağırana sunulacak sonucu tanımlar. JSON biçimi test verisidir. Protobuf alan numaraları ve ağ kodlaması yayımlanacak şemaya tabidir. [Protobuf şeması](../../proto/ocip/v1alpha1/inspection.proto), [Protokol sözleşmesi](../../docs/protocol.md)

## Test ortamı

Her vaka bağımsız bir `Inspect` çağrısıdır. Ortam mTLS ile doğrulanmış tenant, fail-closed adaptör ve [sentetik limit profilini](../../docs/threat-model.md#limitler-ve-sentetik-test-profili) kullanır. `SessionStart` olayında gösterilmeyen ortak değerler `REQUEST`, `BUFFERED`, `text/plain` ve `identity`'dir. Harness her vaka için geçerli bir oturum kimliği üretir. `SessionAccepted` etkin buffered modunu, test limitlerini ve seçilen politika sürümünü doğrular.

| Test politikası | Beklenen davranış |
|---|---|
| `test-allow` | Geçerli gövdeye, boş gövde dahil, `ContentEnd` sonrasında izin verir. |
| `test-mask` | Birleşik UTF-8 girdideki her `é` karakterini `X` ile değiştirir. Değişiklik varsa `MODIFY`, diğer durumda `ALLOW` döner. |
| `test-block` | Kabulden hemen sonra gövdeden bağımsız `BLOCK` kararı üretir. |

## Olayların okunması

- `targets` doğrulanacak tarafı gösterir. Sunucu testi istemci olaylarını sürer ve sunucu mesajlarını doğrular. SDK testi uygun bir sahte eşten sunucu ve taşıma olaylarını alır. `expected` alanı SDK ve hedef gövdesi sonucunu tanımlar. Yalnızca sunucu hedefli bir vakada kabul ölçütü kaydedilen sunucu mesaj ve durumlarıdır.
- Mesajlar yöndeki gözlem sırasıyla listelenir. Sunucu çıktısında küçük test gövdelerinin farklı geçerli parça sınırları olabilir. Harness sıra numarası ve birleşik baytları doğrular. SDK testinde kaydedilen çıkış parçaları sahte eş tarafından aynen gönderilir. Bir test `HalfClose` olayını açıkça listeliyorsa o davranış senaryonun parçasıdır. Diğer buffered vakalarda `ContentEnd` sonrasındaki geçerli yarı kapanış kabul edilir.
- `data_hex` ve `body_hex` ham baytları gösterir. Boş dize sıfır baytlık geçerli gövde, `null` hedefe gövde verilmemesi anlamına gelir. `body_source` kaynağı `ORIGINAL`, `OUTPUT` veya `NONE` olarak belirtir. Son gRPC durumu doğrulanmadan hedefe gövde verilmez.
- `GrpcStatus` ve `HalfClose` taşıma olaylarıdır. Sunucu hatasındaki `reason`, `ocip-error-reason` trailer değerine karşılık gelir. `from: transport` olayı test eşinin enjekte ettiği SDK gözlemidir. Ağ hatası kodunun farklı gRPC uygulamalarında aynı olacağı varsayılmaz.
- `sdk_outcome` test sınıflandırmasıdır. `PROTOCOL_ERROR` geçersiz akışı, `INDETERMINATE` doğrulanamayan kapanışı gösterir. Bunlar Protobuf enum değerleri değildir.

Rust ağ testleri aynı JSON dosyasındaki altı sunucu vakasını ve sekiz istemci vakasını okur. İstemci testinde vakanın kimliği, test eşinin vereceği yanıtı seçmek için politika referansı olarak kullanılır. Test eşi girişin sıra numarasını, ofsetini ve birleşik baytlarını kontrol eder. `MISSING` vakasında HTTP/2 akışı uygulama terminalinden sonra `grpc-status` alanı olmadan kapanır. Gerçek TCP kopması, ağ testlerinde ayrıca sınanır. [Rust uyumluluk testleri](../../crates/ocip-server/tests/local_mtls.rs)
