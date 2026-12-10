"""Orquestación del ETL: carga histórica (backfill) e incremental.

Refactor de ``pipelines/secop_pipeline.py``. Diferencias clave:

* el estado vive en el object store, no en disco;
* cada partición se **compacta** (upsert por ``id_contrato``) en vez de acumular
  archivos ``part-*`` duplicados;
* el backfill descarga por mes para acotar memoria y es **reanudable**;
* **nunca se borran contratos**: si el origen los elimina, siguen en el lake.

Reglas entre particiones (``_apply_batch``):

* ``year=unknown`` -> año real: la versión con fecha se escribe en su año y la
  copia sin fecha sale de ``unknown`` hacia el historial (``fecha_completada``);
* año A -> año B: se conservan ambas copias (evidencia de cambio en el origen);
* año real -> sin fecha: se conserva la versión con fecha y la nueva va al
  historial (``fecha_eliminada_en_origen``).
"""

from __future__ import annotations

import json
import logging
from calendar import monthrange
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import pandas as pd

from secop import diff, history, lake
from secop import index as id_index
from secop.bases import CONTRATOS, STRATEGY_FULL_REFRESH, Base
from secop.budget import Budget
from secop.extract import (
    fetch_all_checked,
    fetch_by_ids,
    fetch_data,
    fetch_snapshot,
)
from secop.schema import SCHEMA_VERSION
from secop.spool import Spool
from secop.state import PipelineState, load_state, save_state
from secop.storage.base import ObjectStore
from secop.transform import to_dataframe

logger = logging.getLogger(__name__)

_SOCRATA_TS = "%Y-%m-%dT%H:%M:%S"

# Ids por lote descargado en el incremental: acota la memoria de cada descarga
# (filas completas de ~95 columnas); los lotes se acopian en disco (secop.spool).
FETCH_CHUNK_IDS = 50_000


@dataclass(slots=True)
class RunResult:
    """Resumen de una corrida del pipeline."""

    mode: str
    #: Versiones de contratos aplicadas al lake (nuevas o actualizadas). No es el
    #: tamaño de las particiones: una partición reescrita en varios lotes cuenta
    #: sólo las filas que llegaron.
    contracts_written: int = 0
    #: Filas totales de cada partición reescrita, al terminar la corrida.
    partitions: dict[str, int] = field(default_factory=dict)
    new_watermark: str | None = None
    skipped: list[str] = field(default_factory=list)
    #: Ids que quedaron sin descargar por el presupuesto de tiempo (los toma la
    #: corrida siguiente: el diff los vuelve a encontrar).
    pending: int = 0
    #: Ids "actualizados" sólo por la hora del mismo día (posible cambio de
    #: formato del origen; ver ``diff.same_day_updates``).
    same_day_updates: int = 0
    #: Versiones reemplazadas de sólo formato descartadas (``secop.noise``).
    format_discarded: int = 0


@dataclass(slots=True)
class Applied:
    """Totales de aplicar lo acopiado al lake."""

    #: Contratos aplicados (nuevos o actualizados).
    contracts: int = 0
    #: Versiones reemplazadas de sólo formato descartadas.
    format_discarded: int = 0


# --------------------------------------------------------------------------- #
# Helpers de extracción por ventana temporal                                  #
# --------------------------------------------------------------------------- #
def _month_windows(year: int) -> list[tuple[str, str]]:
    windows: list[tuple[str, str]] = []
    for month in range(1, 13):
        last_day = monthrange(year, month)[1]
        start = f"{year:04d}-{month:02d}-01T00:00:00"
        end_dt = datetime(year, month, last_day) + timedelta(days=1)
        windows.append((start, end_dt.strftime(_SOCRATA_TS)))
    return windows


def _fetch_frame(where_clause: str, base: Base) -> pd.DataFrame:
    return to_dataframe(fetch_data(where_clause, base=base), base)


def _fetch_year(year: int, base: Base) -> pd.DataFrame:
    """Descarga un año completo, mes a mes, y lo concatena."""
    frames: list[pd.DataFrame] = []
    for month in range(1, 13):
        month_df = _fetch_frame(month_where(year, month, base), base)
        if not month_df.empty:
            frames.append(month_df)
            logger.info("  %04d-%02d -> %d filas", year, month, len(month_df))
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def tail_where(start_year: int, end_year: int, base: Base) -> str:
    """``$where`` de lo que queda fuera de los años: fechas nulas, previas o futuras."""
    col = base.partition_date_column
    return (
        f"{col} IS NULL "
        f"OR {col} < '{start_year:04d}-01-01T00:00:00' "
        f"OR {col} >= '{end_year + 1:04d}-01-01T00:00:00'"
    )


def month_where(year: int, month: int, base: Base) -> str:
    """``$where`` de los registros cuya fecha de partición cae en ese mes."""
    start, end = _month_windows(year)[month - 1]
    col = base.partition_date_column
    return f"{col} >= '{start}' AND {col} < '{end}'"


def _fetch_tail(start_year: int, end_year: int, base: Base) -> pd.DataFrame:
    """Registros fuera del rango de años del bucle: fechas nulas, previas o futuras."""
    return _fetch_frame(tail_where(start_year, end_year, base), base)


# --------------------------------------------------------------------------- #
# Manifest                                                                    #
# --------------------------------------------------------------------------- #
def _write_manifest(store: ObjectStore, state: PipelineState, base: Base) -> None:
    manifest = {
        "base": base.name,
        "dataset_id": base.dataset_id,
        "schema_version": SCHEMA_VERSION,
        "generated_at": datetime.now(UTC).isoformat(),
        "watermark": state.ultima_actualizacion,
        "row_counts": state.row_counts,
        "total_rows": sum(state.row_counts.values()),
        "pendientes": state.pendientes,
        "actualizaciones_mismo_dia": state.actualizaciones_mismo_dia,
    }
    payload = json.dumps(manifest, indent=2, ensure_ascii=False)
    store.put_bytes(base.manifest_key, payload.encode("utf-8"))


def begin_run(store: ObjectStore, mode: str, base: Base) -> pd.DataFrame:
    """Marca la corrida como en curso y devuelve un índice fiable.

    Si la marca ya existía, la corrida anterior se cayó tras escribir alguna
    partición pero antes de guardar el índice: se reconstruye desde el lake.
    """
    if store.exists(base.run_marker_key):
        logger.warning(
            "La corrida anterior de %s no terminó; se reconstruye el índice",
            base.name,
        )
        idx = id_index.build_from_lake(store, base)
    else:
        idx = id_index.load_or_build(store, base)
    _mark_running(store, mode, base)
    return idx


def _mark_running(store: ObjectStore, mode: str, base: Base) -> None:
    marker = {"mode": mode, "started_at": datetime.now(UTC).isoformat()}
    store.put_bytes(base.run_marker_key, json.dumps(marker).encode("utf-8"))


def finish_run(
    store: ObjectStore, idx: pd.DataFrame, result: RunResult, base: Base
) -> None:
    """Persiste índice, estado y manifest. Va al final: sólo tras escribir todo."""
    id_index.save(store, idx, base)
    state = load_state(store, base)
    # Conteos de todo el lake (incluye los años omitidos por ya existir).
    state.row_counts = id_index.row_counts(idx)
    # Informativo: la extracción no depende de él (ver secop.diff). Una base sin
    # columna de versión no tiene watermark: se guarda null, no el valor por defecto.
    if base.version_column is None:
        state.ultima_actualizacion = None
    elif (top := id_index.max_watermark(idx)) is not None:
        state.ultima_actualizacion = top.isoformat()
    state.schema_version = SCHEMA_VERSION
    if result.mode == "incremental":
        # Sólo el incremental mide pendientes del diff; las demás corridas
        # (backfill, revisión) no los cambian.
        state.pendientes = result.pending
        state.actualizaciones_mismo_dia = result.same_day_updates
    save_state(store, state, base)
    _write_manifest(store, state, base)
    store.delete(base.run_marker_key)
    result.new_watermark = state.ultima_actualizacion


# --------------------------------------------------------------------------- #
# Escritura de un lote con reglas entre particiones                           #
# --------------------------------------------------------------------------- #
@dataclass(slots=True)
class _Batch:
    """Lote ya clasificado por partición destino."""

    to_write: pd.DataFrame
    targets: pd.Series
    dated_ids: set[str]
    lost_date: pd.DataFrame


def _index_rows_of(idx: pd.DataFrame, keys: pd.Series) -> pd.DataFrame:
    """Filas del índice cuyas ids están en ``keys`` (las de un lote).

    Se filtra el índice (millones de filas) por las ids del lote, y no al revés:
    con texto de Arrow, ``Series.isin`` recorre en Python los valores buscados.
    Buscar los 6,2 M ids del índice en cada lote tardaba 70-90 s (medido el
    2026-12-10); así pyarrow recorre el índice en bloque y el costo es el del lote.
    """
    wanted = set(keys.dropna().astype(str))
    return idx[idx[id_index.COL_ID].isin(wanted)]


def _classify(known: pd.DataFrame, df: pd.DataFrame, base: Base) -> _Batch:
    """Partición destino de cada fila del lote.

    ``known`` son las filas del índice de las ids del lote (``_index_rows_of``).
    """
    targets = lake.assign_partitions(df, base)
    unknown = targets == lake.UNKNOWN_PARTITION
    dated_ids = set(df.loc[~unknown, base.key].dropna().astype(str))
    in_lake_dated = known.loc[
        known[id_index.COL_PARTITION] != lake.UNKNOWN_PARTITION, id_index.COL_ID
    ]
    # Versiones sin fecha de contratos que sí tienen fecha (en el lake o en el
    # mismo lote): no van a year=unknown, se guardan en el historial.
    has_date = df[base.key].isin(dated_ids) | df[base.key].isin(in_lake_dated)
    lost = unknown & has_date
    return _Batch(
        to_write=df[~lost],
        targets=targets[~lost],
        dated_ids=dated_ids,
        lost_date=df[lost],
    )


def _log_year_changes(
    known: pd.DataFrame, df: pd.DataFrame, targets: pd.Series, base: Base
) -> None:
    """Avisa de contratos que el origen pasó de un año real a otro (se conservan ambos).

    Sólo cuenta los cambios nuevos: el contrato llega a un año donde el lake aún
    no lo tiene, y ya lo tiene en otro año real. Actualizar la copia de un
    contrato que ya estaba en dos años no es un cambio nuevo. ``known`` son las
    filas del índice de las ids del lote.
    """
    dated = known[known[id_index.COL_PARTITION] != lake.UNKNOWN_PARTITION]
    incoming = pd.DataFrame(
        {id_index.COL_ID: df[base.key].astype("string"), "target": targets}
    )
    incoming = incoming[incoming["target"] != lake.UNKNOWN_PARTITION]
    merged = incoming.merge(dated, on=id_index.COL_ID)
    merged["already_there"] = merged["target"] == merged[id_index.COL_PARTITION]
    already = merged.groupby([id_index.COL_ID, "target"])["already_there"].transform(
        "any"
    )
    changed = merged[~already]
    if not changed.empty:
        logger.warning(
            "%d contratos cambiaron de año de inicio en el origen; se conservan "
            "ambas copias (p.ej. %s)",
            changed[id_index.COL_ID].nunique(),
            ", ".join(changed[id_index.COL_ID].astype(str).unique()[:5]),
        )


def stage_batch(spool: Spool, idx: pd.DataFrame, df: pd.DataFrame, base: Base) -> None:
    """Clasifica un lote descargado y lo acopia por partición destino (sin escribir)."""
    if df.empty or base.key not in df.columns:
        return
    known = _index_rows_of(idx, df[base.key])
    batch = _classify(known, df, base)
    _log_year_changes(known, batch.to_write, batch.targets, base)
    spool.add_lost_date(batch.lost_date)
    for partition, group in batch.to_write.groupby(batch.targets):
        spool.add(str(partition), group)
    spool.dated_ids |= batch.dated_ids


def _apply_batch(
    store: ObjectStore,
    idx: pd.DataFrame,
    df: pd.DataFrame,
    detected_at: datetime,
    base: Base = CONTRATOS,
) -> tuple[pd.DataFrame, dict[str, int], Applied]:
    """Escribe un lote en el lake sin borrar contratos.

    Devuelve (índice, filas totales por partición reescrita, totales aplicados).
    """
    with Spool() as spool:
        stage_batch(spool, idx, df, base)
        return apply_spool(store, idx, spool, detected_at, base)


def apply_spool(
    store: ObjectStore,
    idx: pd.DataFrame,
    spool: Spool,
    detected_at: datetime,
    base: Base,
    hidden_motivo: str | None = None,
) -> tuple[pd.DataFrame, dict[str, int], Applied]:
    """Aplica lo acopiado con las reglas entre particiones: una escritura por partición.

    Devuelve (índice, filas totales por partición reescrita, totales aplicados).
    ``hidden_motivo`` lo usa la revisión completa (ver ``lake._record_superseded``).
    """
    written: dict[str, int] = {}
    applied = Applied()
    lost_date = spool.read_lost_date()
    if not lost_date.empty:
        history.append(
            store,
            lost_date,
            partition=lake.UNKNOWN_PARTITION,
            motivo=history.MOTIVO_FECHA_ELIMINADA,
            detected_at=detected_at,
            base=base,
        )
    for partition in spool.partitions():
        merged = lake.upsert(
            store,
            partition,
            spool.read(partition),
            detected_at=detected_at,
            base=base,
            hidden_motivo=hidden_motivo,
        )
        idx = id_index.replace_partition(idx, partition, merged.rows, base)
        applied.contracts += merged.applied
        applied.format_discarded += merged.format_discarded
        if merged.changed:
            written[partition] = len(merged.rows)
    # Después de escribir las versiones con fecha: sacar sus copias de unknown.
    # El índice (fiable gracias a la marca de corrida) evita leer year=unknown
    # cuando ningún id del lote está ahí.
    in_unknown = spool.dated_ids & set(
        idx.loc[idx[id_index.COL_PARTITION] == lake.UNKNOWN_PARTITION, id_index.COL_ID]
    )
    if not in_unknown:
        return idx, written, applied
    remaining = lake.move_out_ids(
        store,
        lake.UNKNOWN_PARTITION,
        in_unknown,
        motivo=history.MOTIVO_FECHA_COMPLETADA,
        detected_at=detected_at,
        base=base,
    )
    if remaining is not None:
        idx = id_index.replace_partition(idx, lake.UNKNOWN_PARTITION, remaining, base)
        written[lake.UNKNOWN_PARTITION] = len(remaining)
    return idx, written, applied


def record_result(
    result: RunResult, written: dict[str, int], applied: Applied | None = None
) -> None:
    # Una partición reescrita en varios lotes queda con su tamaño final.
    result.partitions.update(written)
    if applied is not None:
        result.contracts_written += applied.contracts
        result.format_discarded += applied.format_discarded


# --------------------------------------------------------------------------- #
# Backfill                                                                    #
# --------------------------------------------------------------------------- #
def backfill(
    store: ObjectStore,
    *,
    start_year: int,
    end_year: int,
    force: bool = False,
    only_year: int | None = None,
    base: Base = CONTRATOS,
) -> RunResult:
    """Carga histórica, un año a la vez. Reanudable.

    Siempre fusiona con lo que ya hay en el lake: ``force`` vuelve a descargar
    años existentes, pero nunca elimina contratos que el origen ya no publique.
    Una base ``full_refresh`` se baja completa (los años no aplican).
    """
    if base.strategy == STRATEGY_FULL_REFRESH:
        logger.info("%s se descarga completa; se ignoran años y --force", base.name)
        return _full_refresh(store, base, mode="backfill")
    result = RunResult(mode="backfill")
    years = (
        [only_year] if only_year is not None else list(range(start_year, end_year + 1))
    )
    idx = begin_run(store, "backfill", base)
    run_at = datetime.now(UTC)

    for year in years:
        partition = f"year={year}"
        if not force and store.exists(lake.data_key(partition, base)):
            logger.info("Año %d ya presente, se omite (usa --force para rehacer)", year)
            result.skipped.append(partition)
            continue

        logger.info("Descargando año %d...", year)
        year_df = _fetch_year(year, base)
        if year_df.empty:
            logger.warning("Año %d sin registros", year)
            continue

        idx, written, applied = _apply_batch(store, idx, year_df, run_at, base)
        record_result(result, written, applied)

    if only_year is None:
        logger.info(
            "Descargando registros fuera de rango (nulos / previos / futuros)..."
        )
        tail_df = _fetch_tail(start_year, end_year, base)
        idx, written, applied = _apply_batch(store, idx, tail_df, run_at, base)
        record_result(result, written, applied)

    finish_run(store, idx, result, base)
    return result


# --------------------------------------------------------------------------- #
# Incremental                                                                 #
# --------------------------------------------------------------------------- #
def _chunks(items: list[str], size: int) -> list[list[str]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def incremental(
    store: ObjectStore, base: Base = CONTRATOS, *, max_minutes: float | None = None
) -> RunResult:
    """Pone el lake al día con el origen sin borrar nada.

    Baja la foto ligera del origen, la compara con el índice (``secop.diff``)
    y descarga completos sólo los ids nuevos, actualizados o fuera de su
    partición: contratos nuevos aunque no tengan ``ultima_actualizacion``,
    ``unknown`` que ya tienen fecha, cambios de año y versiones más nuevas.
    Una base ``full_refresh`` se baja completa y se fusiona por contenido.

    Con ``max_minutes`` deja de descargar antes del límite y termina limpia; lo
    que falta queda en ``result.pending`` y lo encuentra la corrida siguiente.
    """
    if base.strategy == STRATEGY_FULL_REFRESH:
        return _full_refresh(store, base, mode="incremental")
    budget = Budget(max_minutes)
    result = RunResult(mode="incremental")
    idx = begin_run(store, "incremental", base)
    run_at = datetime.now(UTC)

    snapshot = fetch_snapshot(diff.snapshot_columns(base), base=base)
    to_fetch = diff.ids_to_fetch(snapshot, idx, base)
    result.same_day_updates = diff.same_day_updates(snapshot, idx, base)
    del snapshot
    # Se descarga todo lo que permita el presupuesto, acopiado en disco, y se
    # aplica al final: cada partición se reescribe una vez, no una por lote.
    with Spool() as spool:
        for n, chunk in enumerate(_chunks(to_fetch, FETCH_CHUNK_IDS)):
            if not budget.can_fetch_more():
                result.pending = len(to_fetch) - n * FETCH_CHUNK_IDS
                budget.log_stop(result.pending)
                break
            stage_batch(
                spool, idx, to_dataframe(fetch_by_ids(chunk, base=base), base), base
            )
        idx, written, applied = apply_spool(store, idx, spool, run_at, base)
        record_result(result, written, applied)

    finish_run(store, idx, result, base)
    return result


def _full_refresh(store: ObjectStore, base: Base, mode: str) -> RunResult:
    """Baja el dataset completo y lo fusiona sin borrar nada.

    Para datasets pequeños sin columna de versión: el hash de contenido decide
    qué contratos cambiaron, y las particiones sin cambios no se reescriben.
    """
    result = RunResult(mode=mode)
    idx = begin_run(store, mode, base)
    run_at = datetime.now(UTC)
    df = to_dataframe(fetch_all_checked(base=base), base)
    idx, written, applied = _apply_batch(store, idx, df, run_at, base)
    record_result(result, written, applied)
    finish_run(store, idx, result, base)
    return result


# --------------------------------------------------------------------------- #
# Reparación de datos escritos por versiones anteriores del ETL               #
# --------------------------------------------------------------------------- #
@dataclass(slots=True)
class RepairReport:
    """Lo que ``repair`` encontró (y, con ``apply``, corrigió)."""

    applied: bool
    #: Ids en year=unknown que además están en un año real (se mueven).
    unknown_with_date: int = 0
    #: Ids en dos o más años reales (evidencia: no se tocan).
    year_changes: int = 0
    backup_prefix: str | None = None
    result: RunResult = field(default_factory=lambda: RunResult(mode="repair"))


def _backup(store: ObjectStore, keys: list[str], at: datetime) -> str:
    """Copia (en el servidor) ``keys`` bajo ``backup/<timestamp>/``."""
    prefix = f"backup/{at.strftime('%Y%m%dT%H%M%SZ')}"
    for key in keys:
        if store.exists(key):
            store.copy(key, f"{prefix}/{key}")
            logger.info("Respaldo: %s -> %s/%s", key, prefix, key)
    return prefix


def repair(
    store: ObjectStore, *, apply: bool = False, base: Base = CONTRATOS
) -> RepairReport:
    """Saca de year=unknown los contratos que ya están en un año real.

    Sin ``apply`` sólo informa. Con ``apply`` respalda antes lo que va a tocar;
    las copias que salen de unknown quedan además en el historial.
    """
    idx = id_index.build_from_lake(store, base)
    part = idx[id_index.COL_PARTITION]
    unknown_ids = set(idx.loc[part == lake.UNKNOWN_PARTITION, id_index.COL_ID])
    dated = idx[part != lake.UNKNOWN_PARTITION]
    dated_ids = set(dated[id_index.COL_ID])
    report = RepairReport(
        applied=apply,
        unknown_with_date=len(unknown_ids & dated_ids),
        year_changes=int(
            (dated.groupby(id_index.COL_ID)[id_index.COL_PARTITION].nunique() > 1).sum()
        ),
    )
    if not apply or not report.unknown_with_date:
        return report

    run_at = datetime.now(UTC)
    report.backup_prefix = _backup(
        store,
        [
            lake.data_key(lake.UNKNOWN_PARTITION, base),
            base.state_key,
            base.manifest_key,
        ],
        run_at,
    )
    _mark_running(store, "repair", base)
    remaining = lake.move_out_ids(
        store,
        lake.UNKNOWN_PARTITION,
        unknown_ids & dated_ids,
        motivo=history.MOTIVO_FECHA_COMPLETADA,
        detected_at=run_at,
        base=base,
    )
    if remaining is not None:
        idx = id_index.replace_partition(idx, lake.UNKNOWN_PARTITION, remaining, base)
        record_result(report.result, {lake.UNKNOWN_PARTITION: len(remaining)})
    finish_run(store, idx, report.result, base)
    return report
