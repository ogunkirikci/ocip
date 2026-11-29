# OCIP geliştirme dokümantasyonu

OCIP, ağ geçidi ile denetim servisi arasındaki bağlantıda ICAP'in yerini almayı hedefleyen, dil bağımsız bir Protobuf/gRPC protokolüdür. Rust referans uygulaması ve Envoy pilotu, tamponlanmış HTTP istek ve yanıt gövdelerinde izin verme, engelleme ve maskeleme akışlarını kapsar.

| Belge | Amaç |
|---|---|
| [Rust geliştirme planı](development-plan.md) | Mimari, protokol tasarım kararları, güvenlik sınırları, fazlar ve çıkış kriterleri |
| [Protokol taslağı](protocol.md) | MVP kapsamı, terminoloji ve mod/içerik desteği |
| [Tehdit modeli](threat-model.md) | Güven sınırları, mTLS kimliği, kaynak limitleri ve audit alanları |
| [Mimari karar kayıtları](adr/README.md) | Taşıma, Rust workspace, buffered profil, hata, adaptör ve streaming kararları |
| [Uyumluluk vektörleri](../tests/conformance/README.md) | Sürümlü, dilden bağımsız buffered test girdileri ve beklenen sonuçlar |
| [Envoy pilotu](envoy-pilot.md) | Sabit sürüm, HTTP eşlemesi ve pilot kabul matrisi |
| [ICAP uyumluluk köprüsü](icap-bridge.md) | Kurulum, destek matrisi ve Squid davranış karşılaştırması |
| [ClamAV denetim motoru](clamav.md) | Yerel tarama motoru kurulumu ve gerçek ICAP karşılaştırması |
| [Geliştirme görevleri](tasks.md) | Görev sırası, bağımlılıklar, teslimatlar ve kabul kriterleri |
| [İlk OCIP taslağı](../OCIP_Development_Plan.md) | Projenin çıkış noktası ve kapsam gerekçesi |

Güncel geliştirme planı bu klasördedir. Tasarım çıktıları [Faz 0 görevlerine](tasks.md#faz-0--protokol-ve-güvenlik) bağlıdır. Uygulamanın ilk çalışma paketi [Rust buffered MVP](tasks.md#faz-1--rust-buffered-mvp) kapsamındadır. Bir tasarım değişikliği fazın kapsamını etkilediğinde plan ve ilgili görev aynı değişiklikte güncellenir.

## Yerel geliştirme kontrolleri

Rust 1.95.0, Rustfmt ve Clippy sürümleri [araç zinciri dosyasında](../rust-toolchain.toml) sabitlenir. Şema kontrolleri Buf 1.75.0 ile çalışır.

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo build --workspace --locked
cargo test --workspace --locked
```

[CI iş akışı](../.github/workflows/ci.yml) aynı Rust komutlarıyla birlikte `buf build` ve `buf lint` çalıştırır. [Buffered MVP şeması](../proto/ocip/v1alpha1/inspection.proto) ve [ağ alanlarının anlamları](protocol.md#protobuf-ağ-sözleşmesi) v1alpha1 kapsamında tanımlıdır. Rust Protobuf kod üretimi ve ilk uyumluluk tabanı OCIP-008 kapsamındadır.

## Yerel mTLS denemesi

Örnek, Rust araç zincirine, Cargo bağımlılıklarının erişilebilir olmasına ve sertifika üretimi için Bash ile OpenSSL'e ihtiyaç duyar. Protobuf kod üretimi derleme sırasında platforma uygun derleyiciyi kullanır.

Workspace bağımlılıkları `Cargo.lock` ile sabitlenir. Bu çalışma alanında araç zinciri `.ocip-tools/` altına kurulduysa komutlardan önce proje kökünde `source .ocip-tools/env.sh` çalıştır.

```sh
cargo test --workspace --locked
bash examples/local/smoke.sh
```

[Smoke testi](../examples/local/smoke.sh) geçici sertifikalar üretir, sunucuyu boş bir loopback portunda başlatır ve ayrı CLI çağrılarıyla üç kararı doğrular. İzin sonucunda orijinal gövde, maskeleme sonucunda değiştirilmiş gövde stdout'a yazılır. Blok sonucu stdout'u boş bırakır ve süreç kodu 3 ile döner. Hata süreç kodu 1 ile bildirilir. [Ağ entegrasyon testleri](../crates/ocip-server/tests/local_mtls.rs)

Ağ testleri için `127.0.0.1` üzerinde dinleme izni gerekir. TCP kopma ve yavaş okuyucu senaryolarını çalıştırmak için `cargo test --locked -p ocip-server --test local_mtls` komutunu kullan.

TCP portu açılamayan bir ortamda Rust sunucusunun TLS, HTTP/2, buffered maskeleme ve istemci süre sınırı akışlarını bellek içi bir bağlantıyla sınayabilirsin. [Bellek içi mTLS testleri](../crates/ocip-server/src/transport_tests.rs)

```sh
cargo test --locked -p ocip-server --lib transport_tests::
```

Rust SDK'da `Client::observe` tek bir örneğin varsayımsal kararını döndürür. Trafikten örnek almak için `Client::start_observer` ile bir gözlem işçisi oluştur. Tam UTF-8 gövdeyi `observer.try_sample(body, direction)` ile sıraya alıp kendi iletim akışına devam et. `observer.stats()` düşürülen ve başarısız olan örnekleri, ayrıca varsayımsal kararları sayar. [Gözlem sözleşmesi](protocol.md#gözlem-modu)

Sunucuyu elle çalıştırmak için aşağıdaki komutları kullan. Sunucuya, bu örnek için üretilen sertifika dizinini ver.

```sh
ocip_tls_dir=$(mktemp -d)
bash examples/local/generate-certs.sh "$ocip_tls_dir"
cargo run --locked -p ocip-server -- 127.0.0.1:5443 "$ocip_tls_dir"
```

Başka bir terminalde `ocip_tls_dir` değerini aynı dizine ayarla ve sentetik gövdeyi gönder.

```sh
printf 'aéb' | cargo run --locked -p ocip-cli -- \
  https://127.0.0.1:5443 localhost "$ocip_tls_dir" test-mask
```

Beklenen gövde `aXb` değeridir. Örnek politikalar ve sertifika kimlikleri yerel geliştirme profiline aittir.
