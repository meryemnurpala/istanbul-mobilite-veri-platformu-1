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
  ON g.kopru = b.kopru
 AND g.saat = b.saat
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
-- Cevap: BroadcastHashJoin. Planda "BroadcastHashJoin [kopru, saat, date_sub(tarih, 7)],
-- [kopru, saat, tarih], Inner, BuildRight" satırında ve altındaki BroadcastExchange'te
-- görülüyor. lake.gold.kopru_saatlik tek dosya ve yalnızca 214.002 bayt (~209 KB);
-- Spark'ın varsayılan yayın eşiği olan 10 MB'ın çok altında. Bu yüzden sağdaki okuma (g)
-- her executor'a kopyalandı; iki tarafı shuffle edip sıralamak gerekmedi, SortMergeJoin'e
-- göre daha ucuz.
-- 2. lake.gold.kopru_haftalik kaç dosyadan oluşuyor? Bu tabloya partition ekler miydiniz? Neden?
-- Cevap: Tablo 1 dosyadan oluşuyor, dosya 261.5 KB. Partition eklemezdim: tablonun tamamı
-- tek ve küçük bir dosya. Uygulama 4'te görüldüğü gibi partition veriyi her bölüm için
-- ayrı küçük dosyalara böler (küçük dosya sorunu); 261 KB'lık bir tabloda okuma
-- hızlanmaz, dosya açma ve metadata yükü artar. Partition ancak tablo yüz MB'lar
-- seviyesine çıkıp sorgular belli bir kolona göre filtrelendiğinde anlamlı olur.
-- 3. Adım 2'nin sonucuna göre bakım ekibi geçen haftanın gece trafiğine hangi köprüde en az güvenebilir?
-- Cevap: Yavuz Sultan Selim Köprüsü'nde (ortalama oynama 13.1 araç); gece 03.00'te
-- haftadan haftaya trafiği en çok bu köprüde değişiyor, ikinci sıradaki Haliç'in (7.2)
-- neredeyse iki katı. En güvenilir köprü Galata (4.5).