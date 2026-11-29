# ADR-001 gRPC taşıması

## Bağlam

Bir denetim oturumu, istemci içerik gönderirken sunucunun kabul, erken bloklama veya çıktı gönderebilmesini gerektirir. Bağımsız istemciler aynı mesaj sırasını ve kapanış kurallarını uygulayabilmelidir.

## Karar

`ocip.v1alpha1` sözleşmesi Protobuf ile tanımlanır. `Inspect`, HTTP/2 üzerinde çift yönlü gRPC çağrısıdır ve her çağrı tek denetim birimine karşılık gelir. Referans ağ profili mTLS kullanır. Uygulama kararı ve son gRPC durumu birlikte değerlendirilir.

## Sonuçlar

Çekirdek durum modeli taşıma tiplerinden bağımsız kalır. Mesaj yönleri, yarı kapanış ve son gRPC durumu uyumluluk testlerinde gözlenir. HTTP ve ICAP eşlemeleri adaptörlerde uygulanır. [Protokol durumları](../protocol.md#buffered-oturum-durumları), [Tehdit modeli](../threat-model.md)
