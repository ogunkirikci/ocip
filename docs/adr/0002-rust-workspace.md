# ADR-002 Rust workspace

## Bağlam

Referans sunucu ile SDK aynı protokol kurallarına uymalıdır. Oturum geçişlerinin taşıma ve adaptör kodundan bağımsız test edilebilmesi gerekir.

## Karar

Referans uygulama bir Cargo workspace içinde geliştirilir. `ocip-proto` şemadan üretilen tipleri, `ocip-core` durum ve denetim kurallarını, `ocip-server` gRPC sunucusunu ve `ocip-client` çağıran tarafın akış doğrulamasını içerir. CLI ve Envoy adaptörü SDK'yı kullanır. Şema ve uyumluluk vektörleri dilden bağımsız kalır.

## Sonuçlar

Cargo araç zinciri ve bağımlılıklar CI için sabitlenir. Protokol davranışı, Rust API'sinin dışından da sınanabilir. Workspace araç zinciri, minimum Rust sürümü ve ilk CI komutları OCIP-007 kapsamında doğrulanır. [Rust mimarisi](../development-plan.md#rust-mimarisi), [Faz 1 görevleri](../tasks.md#faz-1--rust-buffered-mvp)
