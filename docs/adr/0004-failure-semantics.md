# ADR-004 Hata davranışı

## Bağlam

Uygulama kararı ile taşımanın başarısızlığı aynı oturumda görülebilir. Adaptör bu durumda gövdeyi iletip iletemeyeceğini belirleyebilmelidir.

## Karar

Referans profil fail-closed çalışır. İstemci bir terminal mesajdan sonra başarısız gRPC durumu gözlerse oturum sonucu belirsizdir ve bekleyen gövde atılır. Bypass, yalnızca açıkça izin verilen üç altyapı nedeni ve protokoldeki önkoşullar sağlandığında adaptör tarafından uygulanır. SDK ve adaptör her denetim için tek `Inspect` çağrısı başlatır.

## Sonuçlar

Sunucu kararı, istemcinin gözlemlediği sonuç ve adaptörün iletim sonucu ayrı gözlemlerdir. Testler gRPC kapanışı ile terminal uygulama mesajını ayrı doğrular. [Karar ve hata eşlemesi](../protocol.md#hata-ve-karar-eşlemesi)
