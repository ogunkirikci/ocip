# ClamAV denetim motoru

OCIP referans sunucusunun `clamav` politikası, yerel Unix soketi üzerinden çalışan bir `clamd` servisine `INSTREAM` ile HTTP gövdesinin baytlarını gönderir. Tam tarama sonucunda `OK` izin, `FOUND` blok üretir. Geçersiz yanıt, motor hatası ve zaman aşımı denetim hatasına dönüşür. Trafiği karşılayan ağ geçidi bu sonucu uygular. [ClamAV INSTREAM sözleşmesi](https://docs.clamav.net/manual/Usage/ClamdProtocol.html#instream)

## Etkinleştirme

Referans sunucuya çalışan `clamd` soketini ver ve ağ geçidi adaptöründe istek ve yanıt politikası olarak `clamav` seç. Sokete referans sunucu sürecinin erişebilmesi gerekir. Mevcut demo mTLS kaydı bu politikayı tenant A’ya her iki yön için verir.

```sh
ocip-server 127.0.0.1:5443 /path/to/server-tls --clamd-socket /run/clamav/clamd.ctl
ocip-icap 127.0.0.1:1344 https://127.0.0.1:5443 localhost /path/to/client-tls clamav clamav
```

Politika, desteklenen `identity` kodlamalı buffered gövdeleri ve 16 MiB’a kadar akışlı multipart gövdelerini kapsar. Multipart için `clamd` tüm MIME gövdesini alır. Yerel ayrıştırıcı form yapısını ayrıca doğrular. Ağ geçidi adaptörü çıktı parçalarını son karar ve başarılı gRPC kapanışı gelene kadar geçici dosyada tutar. `clamd` tarafında `StreamMaxLength`, `MaxFileSize`, `MaxScanSize` ve limit aşımı davranışını bu bütçeye göre ayarla. Pilot, limit aşımının tespit olarak bildirilmesini sağlayan `AlertExceedsMax yes` kullanır. [OCIP profilleri](protocol.md#mod-ve-içerik-desteği) · [ClamAV soket ve boyut ayarları](https://docs.clamav.net/manual/Usage/ClamdProtocol.html)

## Gerçek ICAP karşılaştırması

Docker pilotu Squid, c-icap `virus_scan`, OCIP referans sunucusu ve tek bir `clamd` süreci çalıştırır. Yerel bir test imzası, ham dosyada, DEFLATE sıkıştırmalı ZIP üyesinde ve 1 MiB üzerindeki multipart dosya parçasında denetim eşleşmesi üretir. Her iki gateway yolu aynı soketi, imza veritabanını ve tarama limitlerini kullanır. c-icap’te `SendPercentData 0`, `PassOnError off` ve Squid’de `bypass=off` kullanılır. [c-icap tarama yapılandırması](https://c-icap.sourceforge.net/c-icap-modules.conf-0.5.x.html)

```sh
docker build -f examples/clamav/Dockerfile -t ocip-clamav-parity:local .
docker run --rm --network none ocip-clamav-parity:local
```

Karşılaştırma izin durumunda tüm özgün baytların korunmasını, blok durumunda HTTP sonucunu ve özgün gövdenin iletilmemesini ölçer. Ayrıca `clamd` durdurularak hata politikası görünür hale getirilir. Pilotun kapsamı zararsız test imzası ve test edilen aktarım kararlarıyla sınırlıdır.

Squid 6.13, c-icap 0.5.10 ve ClamAV 1.4.6 ile her senaryo hem `REQMOD` hem `RESPMOD` yönünde çalıştırıldı. Toplam 14 ölçümün 12’sinde HTTP sonucu ve özgün gövdenin iletim kararı aynıydı.

| Senaryo | ICAP | OCIP |
| --- | --- | --- |
| Temiz ham dosya, ZIP ve 1,25 MiB multipart | `201`, gövde bayt bayt aynı | `201`, gövde bayt bayt aynı |
| İmza eşleşen ham dosya ve ZIP | `403`, özgün gövde iletilmedi | `403`, özgün gövde iletilmedi |
| İmza eşleşen 1,25 MiB multipart | Her iki yönde HTTP zaman aşımı | Her iki yönde `403`, özgün gövde iletilmedi |
| Tarama motoru durduruldu | `500`, özgün gövde iletilmedi | `500`, özgün gövde iletilmedi |

ClamAV kayıtları imza eşleşmelerini iki yol için de doğruladı. Büyük tespitli yüklemede doğrudan c-icap yanıtı `req-hdr` ve `req-body` bölümlerini bildirdi. Squid bu vakada origin’e bir istek başlığı gönderdi, özgün gövdeden 0 bayt aktardı. OCIP yolunda origin’e istek açılmadı. `RESPMOD` vakasında Squid zaman aşımına kadar istemciye 0 yanıt gövdesi baytı iletti.
