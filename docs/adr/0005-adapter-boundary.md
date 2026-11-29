# ADR-005 Adaptör sınırı

## Bağlam

Her kaynak protokolünün kendi çerçeveleme, gövde ve erken yanıt kuralları vardır. İçerik denetim çekirdeği farklı kaynaklarla aynı oturum sözleşmesini kullanmalıdır.

## Karar

Adaptör erişilebilir gövdeyi, yönü ve desteklenen metadata'yı OCIP oturumuna eşler. Kaynak protokolü başlıklarını, çerçevelemeyi ve hedefe iletimi yönetir. Tenant ve politika yetkisini OCIP sunucusu doğrulanmış istemci kimliğinden belirler. İlk HTTP entegrasyonu sabit bir Envoy sürümüyle buffered profilde doğrulanır.

## Sonuçlar

Çekirdek Envoy ve ICAP mesaj tiplerinden bağımsız kalır. Adaptör destek matrisi, istek ve yanıt yönünde bloklama, yeniden yazma, limit ve kapanış davranışını ayrı gösterir. [Güven sınırları](../threat-model.md#güven-sınırları), [Envoy entegrasyonu](../development-plan.md#envoy-entegrasyonu)
