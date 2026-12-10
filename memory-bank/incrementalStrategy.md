# Incremental Strategy

The ETL is incremental, but **not watermark-driven**. Each base has its strategy
(`Base.strategy` in `secop/bases.py`):

- `contratos` (`snapshot_diff`): light snapshot + id index, described below.
- `interadministrativos` (`full_refresh`): ~87 k rows and no version column, so every
  run downloads the whole dataset (`extract.fetch_all_checked`, `rowsUpdatedAt`
  checked before and after) and merges it by content: the multiset of row hashes of
  each contract decides whether it changed. Unchanged partitions are not rewritten; a
  second run with no source changes writes nothing. `backfill` for this base ignores
  years and does the same full refresh.

The rules below (never delete, cross-partition rules, restart, repair) apply to both
bases; in `interadministrativos` they act on the whole contract (all its rows).

---

## Why not a watermark

Measured on 2026-10-09:

- `ultima_actualizacion` is NULL in ~38 % of the source (2.1 M of 5.6 M rows), and new
  contracts usually arrive without it. A `WHERE ultima_actualizacion > X` query never
  sees them (95,467 contracts were missing from R2 because of this).
- datos.gov.co reloads the whole dataset daily: Socrata's `:created_at`/`:updated_at`
  are the same for every row and `:id` changes, so system fields are useless too.

---

## Light snapshot + id index

1. Download a **light snapshot** of the whole source: only `id_contrato`,
   `ultima_actualizacion`, `fecha_de_inicio_del_contrato` (~6 min with 4 parallel
   page requests; 27 min sequential in Dec-2026).
   `rowsUpdatedAt` (metadata API) is checked before and after; if the source was
   reloaded in between, the run aborts without writing (`SourceReloadedError`).
2. Compare it with the **id index** `state/id_index.parquet` (one row per
   `id_contrato` × partition, mirrors the lake) — `secop.diff`. Fetch an id when:
   - it is not in its target partition (new contract, `unknown` that now has a date,
     start-year change), or
   - it is there but the source has a newer `ultima_actualizacion`
     (or the lake has it NULL), or
   - the source dropped its start date and brings a newer version.
3. Download only those ids (`id_contrato in (...)`, 200 per request, 4 requests in
   parallel with one HTTP session per thread) in batches of 50,000 ids. Batches are
   staged on local disk by target partition (`secop/spool.py`) and applied at the end:
   **each partition is rewritten once per run**, not once per batch.

`ultima_actualizacion` in `state/contratos.json` is informational only (max in the
index). A resumed backfill can no longer cause lost updates: each id is compared with
its own version.

Known blind spot of the diff: the source also changes data **without** touching
`ultima_actualizacion` (18.6 % of the replaced versions in a Dec-2026 sample:
`entidad_centralizada`, `valor_pagado`, `nombre_entidad`, supervisor...), and a row
with NULL `ultima_actualizacion` gives no signal at all. The monthly full review
(below) catches both.

---

## Time budget

`secop etl incremental --max-minutos 90` (GitHub Actions): when the elapsed time
reaches `max - 25` minutes (`budget.APPLY_RESERVE_MINUTES`, kept to apply what was
downloaded) no more batches are fetched. The run still applies the staged batches and
always finishes cleanly (index, state, manifest, marker deleted). The ids left out are
stored as `pendientes` in state and manifest; the next run's diff finds them again.

Exit code 75 (`EX_TEMPFAIL`) means the source reloaded during the snapshot (nothing
was written); `.github/scripts/con-reintento.sh` retries only that code, once, after
15 min. Any other failure ends the step.

---

## Monthly full review

`secop etl revisar [--max-minutos 90]` (`secop/review.py`, also in GitHub Actions).
Once per calendar month it downloads the whole dataset month by month of the
partition date (2018-01 … December of the cycle's year, plus a "tail" with NULL,
earlier or later dates) and merges it with `lake.upsert`: the content hash decides
what changed. Versions replaced although the version column did not change go to the
history with motivo `cambio_sin_fecha`; format-only ones to the format archive.

- Units are months; they are applied per quarter (one rewrite of the year partition
  per quarter, bounding memory). Each unit checks `rowsUpdatedAt` before and after;
  on a reload it is retried once and otherwise left pending (never half-applied).
- Progress lives in `state/contratos.json` → `revision: {ciclo, hechos, completa}`.
  An unfinished cycle continues in the next run even if the month changed; a complete
  cycle is not repeated until the next month.
- Measured: one month of 2025 ≈ 97 k rows ≈ 81 s; the whole dataset ≈ 85 min of
  download, so a cycle takes 2–3 weekly runs with a 90-min budget.
- Only for `snapshot_diff` bases (`full_refresh` already compares everything).

---

## Source format change (Oct-2026) and the format archive

Between 2026-10-19 and 2026-10-26 datos.gov.co changed the format of `jbjy-vk9h`:

- `ultima_actualizacion` and other dates went from date-only (`2023-07-31T00:00:00`)
  to date and time with milliseconds (`2023-12-28T10:57:09.589`): 3,717,246 rows with
  a time, 0 at midnight. `10:57` of the same day is "newer" than `00:00`, so the diff
  marked all ~3.7 M dated contracts as updated at once.
- Empty environmental columns (`Base.bulk_filled_columns`) were filled in bulk
  ("No definido" / "No"), and `documentos_tipo` "No" became "No definido".

Consequences: weekly runs #8–#14 (2026-10-26 → 2026-12-07) processed ~500 k ids each,
hit the 120-min job timeout and were cancelled (orphaned process still writing, state
and manifest stale since 2026-10-19). The backlog itself finished: on 2026-12-09 there
were 0 pending ids. 3,775,081 versions were replaced in those 7 weeks (vs 4–17 k per
week before); the classifier marks 2,695,487 (71.4 %) as format-only.

Format-only versions (`secop/noise.py`; every difference is: same-day datetime,
numeric difference < 1, bulk-filled column that was empty, relabelled-to-null column)
are discarded (`lake._record_superseded` counts them; `RunResult.format_discarded`,
shown by the CLI): the lake keeps the source's new version and the history only gets
changes with information. `diff.same_day_updates` counts ids "updated" only by the
time of the same day and warns above 100,000 (they are still downloaded).

History of this decision: the 2,695,487 format-only versions accumulated between
2026-10-26 and 2026-12-07 were first moved to `raw/contratos_historial_formato/` by a
one-off migration (`secop etl separar-formato --aplicar`, 2026-12-10, counts checked
against a backup). The same day the user, who cannot pay for R2 beyond the 10 GB free
tier, decided to delete that archive and all backups and to discard format-only
versions from then on. Without the discard, the first monthly review would have
archived ~2.0 M more: 2,220,488 contracts without `ultima_actualizacion` keep in the
lake the empty environmental columns the source has since filled.

---

## Never delete

Contracts are never removed from the lake, even if the source stops publishing them
(as of 2026-10-09, 491,931 ids in R2 are no longer in the source, mostly `Borrador` /
`Cancelado`). SECOP is a national public record; disappearances are evidence.

- Backfill always merges with existing partitions, also with `--force`.
- Replaced versions go to `raw/contratos_historial/detectado=YYYY-MM-DD/` (see
  `datasetContract.md`), queried with `secop historial`. Only exception: versions that
  differ from their successor solely by source format are discarded (2026-12-10).

---

## Cross-partition rules

- `year=unknown` → real year: the dated version is written to its year; the undated copy
  leaves `unknown` and goes to history (`fecha_completada`).
- Year A → year B: **both copies are kept** in the main lake (evidence of the source
  changing the start date); the run logs a warning.
- Real year → no date in source: the dated version stays; the new undated version goes
  to history (`fecha_eliminada_en_origen`).

---

## Restart

Each run writes `state/run_in_progress.json` first and deletes it last. If it exists
when a run starts, the previous run crashed after writing some partitions but before
saving the index: the index is rebuilt from the lake (~2 min on R2). History is
written before the partition it comes from. Each append is a new file (history is never
read or rewritten); a retried append may store a version twice, but the views show each
(`historial_hash`, `year`, `historial_motivo`) once, so a re-run never loses or
duplicates versions. Backfill is resumable per year; the monthly review per unit.

---

## Repair

`secop etl reparar [--aplicar]` fixes data written by older ETL versions: moves out of
`year=unknown` the contracts that already exist in a real year (to history), after
backing up `year=unknown`, state and manifest under `backup/<timestamp>/`.
