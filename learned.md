# learned.md

Notes from Modules 2.1–2.2: Medallion Architecture, MinIO/Object Storage,
Data File Formats & Partitioning Strategies.

---

## 1. Medallion architecture — what each zone is *for*

| Zone | Purpose | Mutability | Grain |
|---|---|---|---|
| **Bronze** | Raw evidence: exactly what the source sent | Append-only, never edited | As received |
| **Silver** | One agreed, cleaned, deduplicated truth | Rebuilt by jobs | One row per business entity |
| **Gold** | Precomputed business answers | Rebuilt by jobs | Aggregated (date × country × method) |

### Bronze
- It is a **landing place with no rules**: no dropping, no fixing, no renaming.
- Its value is **history + replay**. If my cleaning logic has a bug or a business
  rule changes, I can throw away Silver and re-derive it from untouched Bronze.
  If I had cleaned in place, the original is gone forever.
- **Never overwrite or delete objects in Bronze.** A "correction" is a new file,
  not a replacement. (In my practice repo I deleted/updated objects — fine in a
  sandbox, wrong in production.)

### Silver
- The real reason analysts can't use Bronze directly isn't "messy data" — it's
  **inconsistency**. Every analyst would clean it differently, and two dashboards
  would show two different "correct" revenue numbers.
- Silver does the cleaning **once, in one place**, so everyone inherits the same
  answer: correct types, conformed schema, deduplicated, validated rows.
- **Grain is the decision.** System A = one row per *payment*; System B = one row
  per *attempt*. Different grains for the same real-world thing → I must pick one.
- **"Keep the newest row" is not a rule.** Newest ≠ correct. Correct version:
  filter to the attempt that *actually moved money* (`succeeded`), one row per
  payment.
- **Don't delete bad rows — flag them.** Failed attempts are still truth
  (timeout rates, decline rates). Silver keeps them with `status`; Gold filters.

### Gold
- Gold is **physical, precomputed tables** — *not* a view. A view does the work at
  read time, which is the exact cost we're trying to avoid.
- The arrows go **Silver → Gold**. A data mart/warehouse *is* the Gold serving
  layer; nothing downstream pulls from marts.
- Gold is two things at once: **aggregated** (data volume shrinks) and
  **business-named** (`amount_cents` → `revenue_usd`, `pm_code_3` → `payment_method`).
- It's not a different *file format* — it's a different *shape*:
  - Silver: 50,000,000 rows/day × 30 columns, one row per payment
  - Gold: ~195 rows/day × 6 columns, one row per day × country × method
  - Dashboard scans ~200 rows instead of 50M, with the rules baked in.

---

## 2. MinIO / object storage — how it actually works

- A **bucket** is the top-level container (like a drive): `bronze`, `silver`, `gold`.
- There are **no folders**. Each object has a **key** — the whole string is the
  identifier: `payments/2026/11/20/part-0001.parquet`. The slashes are just
  characters. "Folders" in the UI are **prefixes**.
- **No rename, no move.** Moving an object = copy the whole thing + delete the
  original. A 5 GB "rename" is a 5 GB read and a 5 GB write.
- Therefore: **each zone writes its own new objects**, derived by reading the
  previous zone's objects. "Promoting data" is a *computation*, not a file
  operation.
- Keys are stored **sorted**. That's why prefix listing is cheap: the store does
  a range scan over the key space. But it **cannot** look inside an object to
  filter — that's the query engine's job.

---

## 3. Partitioning

**The problem:** there's no index and no `WHERE` at the storage layer. With one
flat prefix, a job that needs one day pays to touch every file ever written.

**The trick:** put the filter value **in the key**, so the path *is* the filter.

```
silver/payments/date=2026-11-19/part-0001.parquet
```

Query `WHERE date = '2026-11-19'` → engine rewrites to that prefix → the store
lists only that prefix → three years of keys are never enumerated or opened.

Partitioning = **organizing keys by value** (not the same as compaction).

**Over-partitioning = partition explosion.** Add `country` (195) + `payment_method`
(5) + `status` (3) → 2,925 slices/day, all tiny, many empty, tree grows forever.
So: partition on **one or two low-cardinality dimensions you almost always
filter on**; push everything else down to file statistics.

**Why "no partition" still works for other columns:** every Parquet file stores
per-column **min/max** in its footer. If `US` isn't in a file's range, the file is
skipped. But this only helps if values are **grouped** — so **cluster** (sort) or
**Z-order** the data. Statistics over randomly-ordered data are useless.
Table formats (Iceberg/Delta/Hudi) automate this with manifests + stats + blooms.

The ladder:
> **partitioning prunes directories → statistics prune files →
> clustering makes statistics trustworthy → a table format manages it all.**

---

## 4. Small files & compaction

**Why it hurts on object storage:** every object costs a fixed overhead *before
any data is read* — LIST/GET request, connection, footer read (often a 2nd
request), one scheduler task, one catalog entry. ~20–50 ms each.

| File size | Files for 10 GB | Overhead @ ~40 ms/file |
|---|---|---|
| 1 GB | 10 | 0.4 s |
| 128 MB | 80 | 3.2 s |
| 1 MB | 10,240 | **~410 s (7 min)** |

At 1 MB, opening files takes longer than reading them. Tiny blocks also compress
poorly, stats get noisy, `LIST` paginates, manifests balloon.

**Also:** `LIST` returns ~1,000 keys per page — even *finding* files stops being free.

**The distinction that matters:**
- A big **unsplittable stream** (40 GB gzip) = **bad** → 1 task, 1 core.
- A big **splittable Parquet** (2 GB, 16 row groups of 128 MB) = **fine/ideal** →
  row groups become tasks. "A large Parquet file is many 128 MB chunks wearing a
  trench coat."

**Target:** ~**128 MB – 1 GB** per Parquet file. Many medium files.

**The fix for unavoidable small files:** a scheduled **compaction job** in the
layer that collects them (usually **Silver**, sometimes Bronze) — read a time
window of small files, rewrite as a few large ones, remove the originals. Runs on
a schedule (hourly/nightly), invisible to readers. Table formats do it for you
(`OPTIMIZE`, `rewrite_data_files`). Alternate fix: buffer upstream and write less
often (cheapest — but you can't always change the producer).

**Parallelism** = doing many parts at once on many cores. The number of
independent work units decides it.
- 1 × 8 GB gzip, 8 workers → 1 works, 7 idle, ~27 s
- 8 × 1 GB gzip, 8 workers → all busy, ~3.3 s
- **1,000 gzip files still parallelize fine** — the *file list* supplies the work
  units. "Can't split" only bites on enormous single files.

---

## 5. File formats: CSV vs JSON vs Parquet

**CSV** — text, row-major, human-readable.
- Every query reads **every byte of every row**; numbers/dates are text that must
  be parsed on each run.
- No schema, no types, no stats → engine infers, and inference breaks
  (`"N/A"` in a numeric column → column becomes string).
- Commas in quoted fields, escaping, dialects: parsing is not free.

**JSON** — text, but worse for scans: keys repeated on every row, nesting,
optional fields, no types.

**Parquet** — columnar binary.
- Values for a column are stored **contiguously**, and the **footer** records
  each column chunk's byte offset → the reader **jumps straight to it**.
- Column-major (can jump) vs row-major text (must walk from the top).
- **Encoding** smaller than text *before* compression:
  - **dictionary** — 195 distinct strings stored once + small ints per row
  - **run-length** — `US × 500,000` instead of the string 500,000 times
  - **typed numbers** — the integer `10` in a couple of bytes, not `"1"` + `"0"`
- Row groups carry **min/max per column** → files/row groups can be skipped.
- Schema is stored, not guessed.

**Why Parquet is faster — the mechanism list:**
1. No parsing (binary values, stored types)
2. Column isolation (read only named columns)
3. Better compression (same-type, encoded data)
4. Statistics → skip whole row groups
5. Stored schema (no inference failures)

**The arithmetic that explains it:** 2 columns of 30, compressed 5× →
2/30 = 6.7%, ÷ 5 ≈ **1.3%** of the data read. 10 GB CSV → ~130 MB Parquet.
**~75× less data off the network.**

**CSV's advantage is real, just not at scale:** human inspection, universal tools
(Excel), visible bad rows, trivial appends. Parquet needs tooling to look inside.
→ That's why lakes keep **both**: CSV/JSON raw in Bronze (auditable), Parquet in
Silver/Gold (fast). **The format changes because the audience changes.**

---

## 6. Compression

**Snappy** — speed first:
- hash next 4 bytes → one table lookup → emit literal or short copy
- no searching for the longest match, copies max 64 bytes, **no entropy coding**
- ~250 MB/s compress, 1000+ MB/s decompress
- **Default for hot data.**

**gzip** — ratio first:
- LZ77 with a 32 KB window, **searching** for the longest match (multiple probes)
- plus a second stage Snappy doesn't have: **Huffman coding** (count symbol
  frequencies, build code tables, re-encode)
- ~30–50 MB/s compress, ~250–350 MB/s decompress
- Compression ~6–10× slower; decompression ~3–4× slower.

**zstd** — modern middle ground: near-Snappy speed at level 1–3, better ratio.

**Why gzip isn't splittable:** compression makes a file **stateful**. Byte 500,000
only means something if you have the 32 KB window/Huffman table built from
everything before it. A cold start at chunk #4 produces garbage. To start there
you must decompress #1–3 and throw the output away.

**Why Parquet + Snappy *is* splittable:** the **container format** defines the split
points. Each row group's column chunk is compressed **independently** with fresh
codec state. Any machine can decode any block alone.
> **Splittability is granted by the container format, not the codec.**

**The trade-offs to weigh:**
1. Decompression CPU is paid **on every query, forever** (compression is one-time)
2. Unsplittable codecs kill parallelism for huge files
3. Write-side CPU is paid at ingestion

**Rule:** choose the codec by **how often the data is read**, not by how small you
can make it.

| Layer | Codec | Why |
|---|---|---|
| Bronze (cold, read rarely) | gzip / zstd high | ratio matters, CPU rarely paid |
| Silver (hot-ish) | Snappy | frequent reads |
| Gold (hot dashboards) | Snappy | decode speed matters most |

Caveat: many small gzip files still parallelize — file count supplies the units.

---

## 7. Numbers / rules to remember

- Read only what you named: `columns_used / total_columns`
- Target file size: **128 MB – 1 GB**
- Per-object overhead: **~20–50 ms** (request + footer + task)
- Per-object fixed costs dominate below ~1 MB
- `LIST` returns ~1,000 keys per page
- Partition only on: **date** (+ maybe one low-cardinality key)
- Don't partition on high-cardinality columns → partition explosion
- Small files ← over-partitioning / streaming micro-batches
- Fix = **compaction**, in the layer that collected them

---

## 8. Open threads / next

- [ ] Pass Gate: measure CSV vs Parquet (file size + query time) on MinIO and
      compare against my predictions.
- [ ] Project Build: Bronze → partitioned Silver Parquet.
- [ ] Go deeper: how Iceberg/Delta replace folders as the catalog (manifests,
      snapshots, automatic compaction).
- [ ] Trade-off study: partitioning vs clustering cost.
