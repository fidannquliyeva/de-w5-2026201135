# Həftə 5 — PySpark, skew və data lake

**Ad, soyad:** Fidan Quliyeva · **Tələbə ID:** 2026201135 · **Qrup:** M656a

Bütün kod və icra nəticələri: [`w5.ipynb`](w5.ipynb). Spark UI görüntüləri: [`screenshots/`](screenshots/).

## Mühit

| | |
|---|---|
| Kompüter | Apple M1 Pro, **8 nüvə**, **16 GB RAM**, macOS 26.6 |
| Spark | PySpark 4.3.0, `local[*]` (8 thread), `spark.driver.memory=6g`, Java 17 |
| Python | 3.12 (venv), pandas 2.3.3, pyarrow 27, DuckDB 2.0.1 |
| Sessiya | `w5_2026201135` (Spark UI: `01_spark_ui.png`, `02_spark_ui_jobs.png`) |

Bütün müddətlər bu kompüterdə ölçülüb. Hər ölçü 3 icranın **medianıdır** (skew addımında 5). Aksiya kimi
`df.write.format("noop")` istifadə olunub: bütün plan icra olunur, amma nəticə driver-ə yığılmır.

---

## 1. Hazırlıq

`python gen_w5.py 2026201135` → `trips_2026201135/` (3 Parquet faylı, cəmi 82 MB) + `zones_2026201135.csv`.

| Göstərici | Dəyər |
|---|---|
| Sətir sayı | **5 523 617** |
| `rdd.getNumPartitions()` | **8** |
| Zona / rayon | 135 / 12 |

Sxem: `trip_id long`, `pickup_ts timestamp_ntz`, `pickup_zone long`, `distance_km double`, `fare double`, `payment string`;
`zones`: `zone_id int`, `district string`.

**8 partition niyə?** Fayllar kiçikdir (82 MB < 128 MB `maxPartitionBytes`), ona görə Spark bölmə ölçüsünü
`defaultParallelism = 8` nüvəyə görə seçir — hər nüvəyə bir task.

## 2. Təmizləmə

| Problem | Say | Qayda |
|---|---|---|
| `fare < 0` | **10 895** | sətir atılır (səbəbi məlum deyil, 0,2%) |
| `distance_km = 0` | **14** | sətir atılır (gediş olmayıb) |
| hər ikisi eyni sətirdə | 0 | — |
| `fare` / `pickup_ts` null | 0 / 0 | yoxlanıldı |
| Təkrar `trip_id` | 0 | yoxlanıldı |
| `zones`-da olmayan zona | 0 | yoxlanıldı (`left_anti` join) |
| `payment = "CARD "` (böyük hərf + boşluq) | **1 380 527** | `lower(trim(payment))` → `card` |

Nəticə: **5 512 708** təmiz sətir (**10 909** atıldı). Ödəniş: `card` 2 756 258, `cash` 1 379 159, `app` 1 377 291.
Python UDF istifadə olunmayıb: `F.lower`/`F.trim` JVM-də işləyir, Catalyst onları optimallaşdırır; UDF hər sətri
Python prosesinə göndərib qaytarardı.

## 3. Broadcast join və rayon × gün

`district_daily()`: təmiz gedişlər + `F.broadcast(zones)` → `groupBy(district, to_date(pickup_ts))` →
gediş sayı, gəlir (`sum(fare)`), orta məsafə. Nəticə: **1 008 sətir** (12 rayon × 84 gün; generator hər ayın yalnız 1–28-ci günlərini yaradır).

Eyni sorğu Spark SQL ilə (`/*+ BROADCAST(z) */`) yazıldı — nəticələr **tam eynidir** (açar, say, gəlir, orta məsafə: fərq 0).

`explain("formatted")` çıxışı (qısaldılıb, tam variant notebook-da):
```
AdaptiveSparkPlan (11)
+- HashAggregate (10)                  ← yekun aqreqasiya
   +- Exchange (9)                     ← hashpartitioning(district, day, 200)
      +- HashAggregate (8)             ← partial_count / partial_sum / partial_avg
         +- Project (7)
            +- BroadcastHashJoin Inner BuildRight (6)
               :- Filter (2) +- Scan parquet (1)   ← PushedFilters: fare>0, distance_km>0
               +- BroadcastExchange (5) +- Filter (4) +- Scan csv (3)
```

| Join | Median müddət | Qeyd |
|---|---|---|
| **BroadcastHashJoin** | **0,54 s** | böyük cədvəl shuffle olunmur |
| SortMergeJoin (`autoBroadcastJoinThreshold=-1`) | 1,53 s | hər iki tərəf zona üzrə shuffle olunur |

Broadcast **2,8x sürətlidir**. Qeyd: `zones` 10 MB-dan kiçik olduğu üçün Spark onu hint olmadan da avtomatik broadcast edir;
SortMergeJoin-i görmək üçün hədd `-1` edildi.

SortMergeJoin-də skew də göründü (`03_stage_sortmerge_skew.png`): join stage-də bir task **3 324 461 sətir** oxudu və
**879 ms** çəkdi, median task 303 ms. AQE skew-join bunu bölmədi, çünki partition (~76 MB) defolt həddən
(`skewedPartitionThresholdInBytes = 256 MB`) kiçikdir.

Görüntülər: `03_sql_broadcast_join.png`, `03_sql_sortmerge_join.png`, `03_stage_sortmerge_skew.png`.

## 4. Skew

**Skew zonası: 31** — **3 324 460** gediş, təmiz datanın **60,31%**-i (xam datada 3 331 033, yenə 60,31%).
Qalan 134 zonanın hər biri ~0,3% (≈16 500 gediş). Yəni bir zona digərlərindən ~200 dəfə böyükdür.

`F.spark_partition_id()` ilə yoxlama: `repartition(16, "pickup_zone")`-dan sonra bir partition **3 455 614 sətir (62,7%)**,
qalanları 1,5–3,9%.

### Naive groupBy vs salting (AQE söndürülüb, 200 shuffle partition)

| Variant | Median müddət | Reduce stage: median / max task | Bir task-ın max oxuduğu sətir |
|---|---|---|---|
| Naive `groupBy("pickup_zone")` | **0,29 s** | 1 ms / 14 ms | 18 |
| Salted, 2 mərhələ (N = 16) | 0,91 s | 24 ms / 50 ms (+ 2-ci shuffle) | 126 |
| *Window `partitionBy("pickup_zone")`* | *1,34 s* | *3 ms / **829 ms*** | ***3 324 460*** |

Nəticələr eynidir: zona və say tam eyni, gəlir fərqi ≤ 3·10⁻⁷ (float cəmləmə sırası), orta məsafə ~10⁻¹⁴.
Salted variantda orta məsafə `sum(km)/sum(say)` kimi hesablanır — orta-ların ortası səhv olardı.

**Nəticə — salting burada sürətləndirmir, 3x yavaşladır.** Səbəb `explain`-də görünür: `groupBy().agg(count, sum, avg)`
əvvəlcə hər map task-da **qismən aqreqasiya** edir (`partial_count`, `partial_sum`). İsti zonanın ~415 min sətri hər
partition-da 1 sətrə sıxılır, reducer cəmi 8 sətir oxuyur (max 18). Skew shuffle-a çatmadan "əriyir"; salting isə
əlavə bir shuffle stage və 16 dəfə çox aralıq sətir əlavə edir.

Skew **sətirlərin özü** açar üzrə köçürüləndə ağrıdır: window (`829 ms` vs median `3 ms`, bir task bütün 3,3 milyon
sətri emal edir) və SortMergeJoin. Orada map-side combine mümkün deyil — salting/AQE skew-join məhz o hallar üçündür.

Görüntülər: `04_stage_groupby_naive.png`, `04_stage_groupby_salted.png`, `04_stage_window_skew.png`, `04_task_durations.png`.

![task müddətləri](screenshots/04_task_durations.png)

## 5. Performans parametrləri

### `spark.sql.shuffle.partitions` (rayon × gün sorğusu)

| AQE | shuffle.partitions | Median s | Son stage-in task sayı |
|---|---|---|---|
| açıq | 200 | 0,30 | 1 |
| açıq | 8 | 0,23 | 1 |
| söndürülüb | 200 | 0,37 | **200** |
| söndürülüb | 8 | **0,20** | 8 |

Aqreqasiyadan sonra cəmi ~2 000 sətir qalır. AQE söndürüləndə 200 partition = 200 demək olar ki, boş task
(hər biri planlaşdırma xərci) → 8 partition 1,85x sürətlidir. AQE açıq olanda kiçik partition-ları özü **1 task-a birləşdirir**
(coalesce), ona görə 200 ilə 8 arasındakı fərq kiçilir. 8 nüvəli maşında və bu ölçüdə 8 kifayətdir; böyük datada 200 daha təhlükəsizdir.

### `cache()` — eyni DataFrame-dən iki aqreqasiya

`base` = təmiz gedişlər + broadcast join + `day` sütunu; aqreqasiyalar: rayon × gün və zona × ödəniş.

| Variant | Median s |
|---|---|
| cache-siz (hər aqreqasiya Parquet-i yenidən oxuyur) | 0,77 |
| cache ilə (yaddaşdan) | **0,61** |
| cache-in doldurulması (bir dəfə) | 2,06 |

Cache yaddaşda 169 MB tutdu. İki aqreqasiya 0,16 s qazandırır, amma doldurulması 2,06 s çəkir → yalnız eyni DataFrame
~13+ dəfə istifadə olunsa sərf edir. Parquet sütunlu və sıxılmış olduğu üçün təkrar oxumaq onsuz da ucuzdur.

## 6. Data lake

`district_daily` nəticəsi `partitionBy("day")` ilə `lake/district_daily/` qovluğuna yazıldı:

- **84 qovluq** (`day=2026-01-01` … `day=2026-03-28`), **84 Parquet fayl** (hər qovluqda 1), cəmi 128 KB.
- Hər qovluqda 1 fayl olmasının səbəbi: AQE son stage-i 1 partition-a birləşdirdi; 1 task hər günə bir fayl yazır.
  AQE olmadan 200 task hər gün üçün ayrıca fayl yaza bilərdi (*small files* problemi).

Bir günü (`day = 2026-02-14`) filtrləyən sorğu — planda partition pruning (`06_sql_partition_pruning.png`):
```
Scan parquet
PartitionFilters: [isnotnull(day#3647), (day#3647 = 2026-02-14)]
```
SQL metrikaları: `number of partitions read: 1`, `number of files read: 1` (84-dən), 12 sətir.

### Spark lazım idimi? DuckDB ilə ölçü

| Sorğu | Spark (median s) | DuckDB (median s) |
|---|---|---|
| rayon × gün (oxuma + təmizləmə + join + agg) | 0,41 | **0,05** |
| zona üzrə groupBy | 0,11 | **0,03** |
| sessiyanın açılması (JVM) | 5,29 | 0 |

DuckDB nəticəsi Spark ilə eynidir. **Bu data üçün Spark lazım deyildi:** 5,5 milyon sətir / 82 MB bir kompüterin
yaddaşına rahat sığır, DuckDB eyni sorğunu ~8x tez icra edir və JVM, sessiya, shuffle xərci yoxdur.
Spark data bir maşına sığmayanda (yüzlərlə GB–TB), klaster lazım olanda və ya mövcud Spark/data lake ekosistemində
işləyəndə mənalıdır.

## Məsləhətlərdən öyrəndiklərim

- **`explain("formatted")`** — plan nömrələnmiş addımlarla oxunur; `PushedFilters` filtrlərin Parquet oxunuşuna endiyini, `partial_*` funksiyaları isə map-side aqreqasiyanı göstərdi.
- **`F.spark_partition_id()`** — skew-u Spark UI-a girmədən rəqəmlə gördüm: bir partition-da 62,7% sətir.
- **`setJobDescription`** — Spark UI-da hər job addım adı ilə görünür (`02_spark_ui_jobs.png`), stage tapmaq asanlaşdı.
- **AQE-ni söndürmək** — AQE 200 boş task-ı 1-ə birləşdirir; söndürəndə 200 partition-un real xərci görünür.
- **DuckDB** — eyni aqreqasiya ~8x tez; "böyük data" mənim kompüterim üçün böyük deyil.

## Maraqlı sual

> 16 nüvəli kompüterdə bir task 30 s, qalan 15 task 1 s çəkirsə, iş nə qədər çəkir?

**~30 saniyə.** 16 task 16 nüvədə paralel başlayır; 15-i 1 s-də bitir, stage isə ən yavaş task bitənə qədər bitmir
(növbəti stage hamısını gözləyir). Ümumi iş 45 nüvə-saniyədir, mümkün olan 16 × 30 = 480 nüvə-saniyədən cəmi ~9%-i
istifadə olunur — 15 nüvə 29 s boş dayanır. Skew-un mahiyyəti budur: müddəti orta task yox, ən yavaş task təyin edir.
