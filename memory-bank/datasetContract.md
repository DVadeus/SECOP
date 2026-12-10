# Dataset Contract

The lake holds two **bases** (`secop/bases.py`). Every ETL and query function takes a
`base`; the default is `contratos`, so the original behaviour is unchanged.

| | `contratos` | `interadministrativos` |
|---|---|---|
| Dataset | `jbjy-vk9h` (SECOP II contracts) | `s484-c9k3` (interadministrative agreements, SECOP I and II) |
| Size (2026-10) | ~6.1 M rows, 95 columns | ~87 k rows, 27 columns |
| Key | `id_contrato` (one row per contract) | `id_contrato` (**several rows per contract** in SECOP I: one per party / `origen_de_los_recursos`) |
| Version column | `ultima_actualizacion` (NULL in ~38 %) | none |
| Partition date | `fecha_de_inicio_del_contrato` | `fecha_inicio_del_contrato` (whole contract → earliest valid year) |
| Strategy | `snapshot_diff` (see `incrementalStrategy.md`) | `full_refresh` |
| File per partition | `data.parquet` | `interadministrativos.parquet` |
| State / index | `state/contratos.json`, `state/id_index.parquet` | `state/interadministrativos.json`, `state/interadministrativos_id_index.parquet` |
| Manifest / run marker | `_manifest.json`, `state/run_in_progress.json` | `_manifest_interadministrativos.json`, `state/interadministrativos_run_in_progress.json` |

Partition

year(partition date). NULL dates or years outside [2000, current_year + 2] go to
`year=unknown`.

Layout

`raw/contratos/year=YYYY/<data_file>` — both bases share the year folders; exactly one
compacted file **per base** per partition. Each reader globs only its own file
(`year=*/data.parquet`, `year=*/interadministrativos.parquet`), so views never mix and
legacy `part-*.parquet` are ignored.

`raw/contratos_historial/detectado=YYYY-MM-DD/<stem>-<HHMMSSffffff>-<year>-<motivo>.parquet`
— replaced versions per base (`<stem>` = `data` or `interadministrativos`), with `year`
(partition of origin), `historial_motivo`, `historial_detectado_utc`, `historial_hash`.
Append-only: every append is a new file, existing files are never rewritten (the only
exception was the one-off `separar-formato` migration of 2026-12-10, with backup; the
command has since been removed). Files written before Dec-2026
are named `<data_file>` (one per day) and are still read. Views glob
`detectado=*/<stem>*.parquet` and show each (`historial_hash`, `year`,
`historial_motivo`) once.

`historial_motivo`: `version_reemplazada`, `fecha_completada`,
`fecha_eliminada_en_origen`, `cambio_sin_fecha` (monthly review: content changed but
the version column did not).

Replaced versions that only differ by source format (`secop/noise.py`, see
`incrementalStrategy.md`) are **discarded**, not stored (user decision of 2026-12-10:
they carry no information and R2 must stay within the 10 GB free tier). The
2,695,487 accumulated between 2026-10-26 and 2026-12-07 were moved on 2026-12-10 to
`raw/contratos_historial_formato/` (motivo `cambio_formato_origen`), and that archive
was deleted the same day.

`backup/<timestamp>/` — backups (e.g. `etl reparar`). Views exclude any path
containing `/backup/`. All backups were deleted on 2026-12-10 for cost; measure the
bucket and ask the user before creating new ones.

Storage

Parquet Snappy, in Cloudflare R2 (bucket `secop`).

Encoding

UTF-8

Timezone

UTC

Null Handling

Never replace NULL values automatically.

Known typing gap: since Oct-2026 the source publishes `documentos_tipo` with three
values ("Si", "No", "No definido"), but the column is typed as a Si/No boolean, so
"No definido" (918,914 rows) is stored as NULL. Documented, schema unchanged.

Deletion

Never delete a contract from the lake, even if the source no longer publishes it.
Replaced versions go to the history; the only exception is versions that differ from
their successor solely by source format, which are discarded (2026-12-10).

Dedup — `contratos`

Within a partition, keep one row per `id_contrato`: the greatest
`ultima_actualizacion` wins; on a tie (or both NULL) the most recently downloaded wins.
Every losing version whose content differs is appended to the history.

Dedup — `interadministrativos` (grouped)

The unit of version is the whole contract (all its rows). Identical rows within a
contract are collapsed. If the contract's rows (multiset of content hashes) did not
change, it is kept as is and the partition is not rewritten; if any row changed, all
previous rows go to the history and the new rows replace them.

Across partitions (both bases)

The same `id_contrato` may legitimately appear in two real years (the source changed
its start date — kept as evidence). It must never appear both in `year=unknown` and in
a real year.

Column mapping between bases and the combined query view `contratos_todos` (both bases
in one query, no data stored): `columnMapping.md`.

State

`state/<base>.json` also stores `pendientes` (ids the last incremental left for the
next run because of its time budget), `actualizaciones_mismo_dia` (ids "updated" only
by the time of the same day) and `revision` (monthly review progress). The manifest
repeats `pendientes` and `actualizaciones_mismo_dia`.

Watermark

`ultima_actualizacion` in `state/<base>.json` is informational. Bases without a version
column (interadministrativos) store `null` and the CLI shows "no aplica".
