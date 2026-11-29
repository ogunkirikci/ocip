# ADR-006 Güvenli streaming yayını

## Bağlam

Yayımlanan bir önek geri alınamaz. Bir algoritma ancak gelecekteki girdiye olan bağımlılığı sınırlı ve doğrulanabilir olduğunda önek hakkında kesin karar verebilir.

## Karar

Streaming modu yalnızca önek yayınına izin veren ve birleşik sonlu pencere garantisi sunan politikalara açılır. Gövdenin tamamı için atomik blok isteyen politika başlangıçta buffered moda alınır veya reddedilir. Oturum içindeki buffered geçiş ilk çıktıdan önce, önceki girdinin tamamı eldeyken ve buffered bütçe uygunsa yapılır.

## Sonuçlar

Giriş ve çıktı kredileri ayrılan tamponlar üzerinden uygulanır. Kontrol mesajlarının ilerlemesi, chunk bölünmelerinden bağımsız UTF-8 doğruluğu ve ilk çıktıdan sonraki kısmi blok test edilir. Bu kurallar Faz 2 sözleşmesine aittir. [Güvenli streaming sözleşmesi](../protocol.md#güvenli-streaming-sözleşmesi)
