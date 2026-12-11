-- Oturum 6 | Ödev: bir hafta önceyle karşılaştırma
-- Bu dosyayı siz dolduruyorsunuz. Çalıştırma, terminalde depo kökünden:
--   bash oturumlar/06/spark.sh -f spark/kopru_haftalik.sql
-- Dosya kendi başına çalışır: ikinci kez çalıştığında aynı tabloyu verir.

-- Adım 1. lake.gold.kopru_haftalik tablosu
-- Kaynak: lake.gold.kopru_saatlik. Her köprü, gün ve saat için bir satır. Kolonlar:
--   kopru, tarih, saat, ort_arac  kaynak tablodaki gibi
--   gecen_hafta                   aynı köprüde, 7 gün önce, aynı saatteki ort_arac
--   fark                          ort_arac - gecen_hafta, bir ondalıkla
-- 7 gün önceki satırı olmayan satırlar tabloya girmez.
CREATE OR REPLACE TABLE lake.gold.kopru_haftalik
USING iceberg
AS
SELECT b.kopru, b.tarih, b.saat, b.ort_arac,
       g.ort_arac AS gecen_hafta,
       round(b.ort_arac - g.ort_arac, 1) AS fark
FROM lake.gold.kopru_saatlik b
JOIN lake.gold.kopru_saatlik g
  ON b.kopru = g.kopru
 AND b.saat = g.saat
 AND g.tarih = date_sub(b.tarih, 7);

-- Adım 2. Bakım ekibinin sorusu: gece 03.00'te trafiği haftadan haftaya en çok oynayan köprü
-- Her köprü için saat 3 satırlarında fark'ın mutlak değerinin ortalaması (abs), büyükten küçüğe.
SELECT kopru, round(avg(abs(fark)), 1) AS ort_oynama
FROM lake.gold.kopru_haftalik
WHERE saat = 3
GROUP BY kopru
ORDER BY ort_oynama DESC;

-- Performans notu. Her sorunun altındaki Cevap satırını doldurun; satırlar -- ile başlar.
-- 1. Spark Adım 1'deki join için hangi stratejiyi seçti? Planın hangi satırında gördünüz, neden bu stratejiyi seçti?
-- Cevap: Spark, BroadcastHashJoin stratejisini seçti. EXPLAIN çıktısındaki Physical Plan içinde
-- '+- BroadcastHashJoin [kopru#38, saat#40, date_sub(tarih#39, 7)], [kopru#44, saat#46, tarih#45], Inner, BuildRight, false'
-- ve '+- BroadcastExchange ...' satırlarında görülüyor. Kaynak tablo lake.gold.kopru_saatlik (.files tablosuna göre)
-- yalnızca 1 dosya ve 208.9 KB boyutunda olduğu için Spark'ın varsayılan 10 MB broadcast eşiğinin çok altındadır;
-- bu yüzden maliyetli shuffle ve sıralama gerektiren SortMergeJoin yerine küçük tabloyu belleğe yayarak BroadcastHashJoin seçti.
-- 2. lake.gold.kopru_haftalik kaç dosyadan oluşuyor? Bu tabloya partition ekler miydiniz? Neden?
-- Cevap: lake.gold.kopru_haftalik.files sorgusuna göre tablo 1 dosyadan oluşuyor ve ortalama dosya boyutu 260.8 KB.
-- Bu tabloya partition eklemezdim. Uygulama 4'te yaklaşık 208.9 KB'lık lake.gold.kopru_saatlik tablosuna tarihe göre
-- partition eklendiğinde tablonun yüzlerce çok küçük dosyaya (her gün için birkaç KB) bölündüğü, dosya açma ve metadata
-- maliyeti (küçük dosya sorunu) nedeniyle sorguların hızlanmak yerine yavaşladığı görüldü. Partition yalnızca her bölümde
-- yüzlerce MB veri olduğunda kazandırır; 260.8 KB'lık tek dosyalık bu tablo için gereksiz ve zararlıdır.
-- 3. Adım 2'nin sonucuna göre bakım ekibi geçen haftanın gece trafiğine hangi köprüde en az güvenebilir?
-- Cevap: Yavuz Sultan Selim Köprüsü. Adım 2 sonucuna göre gece 03.00'te haftadan haftaya ortalama mutlak oynama
-- en yüksek 13.1 araç ile Yavuz Sultan Selim Köprüsü'ndedir (ardından Haliç Köprüsü 7.2, 15 Temmuz Şehitler Köprüsü 6.0,
-- Fatih Sultan Mehmet Köprüsü 5.5 ve en istikrarlı olan Galata Köprüsü 4.5). Bu nedenle bakım ekibi geçen haftanın
-- gece trafiğine en az Yavuz Sultan Selim Köprüsü'nde güvenebilir.
