# Süni intellekt istifadəsi

**Alət:** Claude Code (Anthropic, model Claude Opus 5.5), terminalda.

## Harada və necə istifadə olundu

| Hissə | AI nə etdi | Mən nə etdim |
|---|---|---|
| Mühit | Python 3.12 venv qurdu, paketləri quraşdırdı, `PYSPARK_PYTHON` uyğunsuzluğunu tapdı | Nəticəni yoxladım |
| Data | `gen_w5.py 2026201135` əmrini işə saldı | ID-ni verdim |
| Addım 1–2 | Kodu yazdı; addım 1-i mən Jupyter-də işə saldım | Spark UI və terminal şəkillərini çəkdim |
| Addım 3–6 | Notebook kodunu yazdı və `jupyter nbconvert --execute` ilə icra etdi | Nəticələri oxudum, izahları yoxladım |
| Skew analizi | Əvvəlcə ayrıca sınaq skriptləri ilə yoxladı ki, `groupBy` skew-u map-side combine ilə gizlədir; window-u müqayisə kimi əlavə etdi | — |
| Spark UI görüntüləri (02–06) | Event log yandırdı, Spark History Server-dən headless Chrome ilə çəkdi | — |
| `REPORT.md`, `DECISIONS.md` | Notebook-dakı ölçülərə əsasən yazdı | Oxudum |
| Git | Commit-ləri etdi (`Co-Authored-By: Claude` qeydi ilə) | — |

Bütün rəqəmlər notebook-un mənim kompüterimdə icrasından götürülüb; AI heç bir rəqəmi uydurmayıb.

## Müdafiə üçün izah edə bilməli olduğum əsas məqamlar

- Fiziki plan: `Scan parquet` (PushedFilters) → `BroadcastHashJoin` → `HashAggregate (partial)` → `Exchange` → `HashAggregate (final)`.
- Niyə salting burada kömək etmədi (partial aggregation) və harada edərdi (window, sort-merge join).
- `shuffle.partitions` 200 → 8 dəyişəndə nə baş verir, AQE coalesce bunu necə dəyişir.
- Partition pruning: `PartitionFilters` və "number of files read: 1".
