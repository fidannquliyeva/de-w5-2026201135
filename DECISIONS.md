# Qərar jurnalı

## 1. Partition sayı: `spark.sql.shuffle.partitions` — AQE açıq, defolt 200 saxlanıldı

- **Qərar:** defolt 200 + AQE (açıq) — AQE kiçik partition-ları özü birləşdirir.
- **Rədd edilən alternativ:** AQE-siz sabit 8 partition.
- **Səbəb:** AQE söndürüləndə 8 partition 200-dən 1,85x sürətli idi (0,20 s vs 0,37 s) — aqreqasiyadan sonra cəmi ~2 000
  sətir qalır və 200 task-ın çoxu boşdur. Amma AQE açıq olanda fərq kiçikdir (0,23 s vs 0,30 s), çünki son stage onsuz
  da 1 task-a birləşir. Sabit 8 yalnız bu data ölçüsü və bu maşın üçün doğrudur; data böyüsə partition-lar böyüyüb
  yaddaşa sığmaya bilər. AQE ilə 200 hər iki halda təhlükəsizdir.

## 2. Join strategiyası: broadcast hash join

- **Qərar:** `F.broadcast(zones)` / SQL-də `/*+ BROADCAST(z) */`.
- **Rədd edilən alternativ:** SortMergeJoin (`autoBroadcastJoinThreshold = -1`).
- **Səbəb:** `zones` 135 sətirdir (bir neçə KB). Broadcast böyük cədvəli shuffle etmir: 0,54 s vs 1,53 s (2,8x).
  Üstəlik SortMergeJoin zona üzrə shuffle etdiyi üçün skew-a həssasdır: bir task 3,3 milyon sətir (60%) oxudu və
  879 ms çəkdi, median 303 ms. Broadcast join-də skew ümumiyyətlə problem deyil — hər task öz partition-unu
  lokal cədvəllə birləşdirir. Hint açıq yazıldı ki, plan statistikadan asılı olmasın.

## 3. Partition açarı (data lake): `day`

- **Qərar:** `partitionBy("day")` → 84 qovluq, hər birində 1 fayl.
- **Rədd edilən alternativlər:** (a) `district` — cəmi 12 qovluq, amma tipik sorğu tarix aralığına görədir;
  (b) `day` + `district` — 1 008 qovluq, hər birində ~1 sətirlik fayl (*small files* problemi);
  (c) `pickup_zone` — skew-a görə bir qovluq datanın 60%-ni tutardı.
- **Səbəb:** gün sorğularda ən çox istifadə olunan filtrdir və partition pruning-i təmin edir: bir günlük sorğu 84
  fayldan yalnız 1-ni oxudu. Günlər bərabər paylanıb (skew yoxdur). Qeyd: bu nəticə cədvəli kiçikdir (128 KB) —
  real lake-də belə kiçik cədvəli ay üzrə partitionlamaq və ya ümumiyyətlə partitionlamamaq daha yaxşı olardı.

## 4. Skew: salting-i istehsal sorğusunda istifadə etməmək

- **Qərar:** zona üzrə `count/sum/avg` üçün adi `groupBy` saxlanıldı.
- **Rədd edilən alternativ:** iki mərhələli salting (N = 16).
- **Səbəb:** ölçüldü — salting 3x yavaşdır (0,91 s vs 0,29 s). Qismən aqreqasiya (map-side combine) isti zonanı
  shuffle-dan əvvəl sıxır, reducer zona başına cəmi 8 sətir oxuyur. Salting yalnız sətirlər açar üzrə köçürüləndə
  (window, sort-merge join, `collect_list`) fayda verər; bu hallar üçün də ilk addım AQE skew-join hədlərini
  tənzimləməkdir.

## 5. Təmizləmə qaydası: mənfi `fare` atılır, `abs()` edilmir

- **Qərar:** `fare <= 0` və `distance_km <= 0` sətirləri atılır.
- **Rədd edilən alternativ:** `abs(fare)` ilə düzəltmək.
- **Səbəb:** mənfi işarənin səbəbi bilinmir (geri ödəniş də ola bilər). Cəmi 10 909 sətir (0,2%) — atmaq gəlir
  rəqəmlərini əhəmiyyətli dəyişmir, yanlış "düzəliş" isə səssiz səhv yaradardı.
