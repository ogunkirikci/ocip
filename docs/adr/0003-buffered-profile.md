# ADR-003 Buffered MVP profili

## Bağlam

Bazı politikalar gövdenin tamamını değerlendirmeden güvenli bir iletim kararı veremez. İlk uygulama, gövde ile karar arasındaki ilişkiyi sınırlı bir içerik profiliyle doğrulamalıdır.

## Karar

İlk profil `BUFFERED` modunda `identity` kodlamalı UTF-8 düz metin işler. Sunucu dönüşümün tamamını limitler içinde oluşturup doğrular. SDK geçerli terminal mesaj ve gRPC `OK` sonrasında orijinal gövdeyi veya doğrulanmış dönüşümü kullanır. Politika, kalan baytlardan bağımsız kesin bloklama kararı verebiliyorsa oturum erken sonlanabilir.

## Sonuçlar

Her yön ayrı bir denetim oturumudur. Girdi ve çıktı için ayrı boyut limitleri uygulanır. Boş gövde ve boş dönüşüm arasındaki ayrım terminal kararla korunur. [MVP profili](../protocol.md#mod-ve-içerik-desteği), [Kaynak limitleri](../threat-model.md#limitler-ve-sentetik-test-profili)
