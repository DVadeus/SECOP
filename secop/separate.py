"""Migración única: separar del historial las versiones que sólo difieren por formato.

Entre el 2026-10-26 y el 2026-12-07 el historial de contratos recibió ~3,77 M
versiones ``version_reemplazada``, ~74 % de ellas sólo por el cambio de formato
del origen (ver ``secop.noise``). Este módulo las mueve, sin borrarlas, al
archivo ``Base.format_history_prefix`` con motivo ``cambio_formato_origen``:

1. Baja a un directorio temporal los archivos de historial del periodo y las
   particiones del lake que hacen falta.
2. Para cada versión busca la que la reemplazó: la siguiente del mismo
   contrato en el historial o, si no hay, la vigente en el lake.
3. Clasifica con ``noise.format_only`` por años y cubetas de ids (DuckDB lee
   fuera de memoria; pandas sólo ve una cubeta a la vez).
4. Con ``apply``: respalda los archivos de historial afectados, escribe primero
   las versiones de formato en su archivo y después reescribe cada archivo de
   historial sin ellas, verificando que las filas cuadren.
"""

from __future__ import annotations

import logging
import math
import tempfile
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pandas as pd

from secop import history, lake, noise
from secop.bases import CONTRATOS, Base
from secop.storage.base import ObjectStore

logger = logging.getLogger(__name__)

#: Versiones por tanda al clasificar (acota la memoria de pandas).
BUCKET_ROWS = 150_000
#: Inicio del cambio de formato del origen (primera corrida afectada).
DEFAULT_SINCE = "2026-10-26"
_AUX = ("detectado", "_archivo")


@dataclass(slots=True)
class SeparateReport:
    """Lo que la separación encontró (y, con ``apply``, movió)."""

    applied: bool
    #: Día de detección -> (versiones reemplazadas revisadas, de sólo formato).
    by_day: dict[str, tuple[int, int]] = field(default_factory=dict)
    backup_prefix: str | None = None

    @property
    def candidates(self) -> int:
        return sum(c for c, _ in self.by_day.values())

    @property
    def format_only(self) -> int:
        return sum(f for _, f in self.by_day.values())


def _day_of(key: str) -> str:
    return key.split("detectado=", 1)[1].split("/", 1)[0]


def history_files(
    store: ObjectStore, base: Base, since: str, until: str | None
) -> list[str]:
    """Archivos de historial de ``base`` con día de detección en [since, until]."""
    stem = history.file_stem(base)
    keys = []
    for key in store.list_keys(f"{base.history_prefix}/"):
        name = key.rsplit("/", 1)[-1]
        if "detectado=" not in key or not name.startswith(stem):
            continue
        day = _day_of(key)
        if day >= since and (until is None or day <= until):
            keys.append(key)
    return sorted(keys)


def _download(store: ObjectStore, keys: list[str], root: Path) -> None:
    for key in keys:
        target = root / key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(store.get_bytes(key))
        logger.info("Descargado %s", key)


def _history_view(con: duckdb.DuckDBPyConnection, root: Path, base: Base) -> None:
    pattern = (root / base.history_prefix).as_posix() + "/detectado=*/*.parquet"
    # Ruta con "/" en cualquier sistema: se compara con Path.as_posix() al reescribir.
    con.execute(
        "CREATE OR REPLACE VIEW h AS SELECT * EXCLUDE (filename), "
        "replace(filename, '\\', '/') AS _archivo "
        f"FROM read_parquet('{pattern}', hive_partitioning => true, "
        "union_by_name => true, filename => true) "
        f"WHERE {history.COL_MOTIVO} = '{history.MOTIVO_VERSION}'"
    )


def _successors(
    cand: pd.DataFrame, current: pd.DataFrame, key: str
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Versión que reemplazó a cada fila: la siguiente del historial o la vigente.

    Devuelve ``(cand, succ)`` alineados por posición. Si un contrato ya no
    está en la partición del lake, su sucesora queda vacía y la fila cuenta
    como cambio real (no se mueve).
    """
    cand = cand.sort_values([key, history.COL_DETECTADO], kind="stable")
    cand = cand.reset_index(drop=True)
    is_last = cand.groupby(key, sort=False).cumcount(ascending=False) == 0
    from_hist = cand.groupby(key, sort=False).shift(-1)[~is_last]
    from_hist[key] = cand.loc[~is_last, key]
    vigente = current.drop_duplicates(key).set_index(key)
    from_lake = vigente.reindex(cand.loc[is_last, key]).reset_index()
    from_lake.index = cand.index[is_last]
    succ = pd.concat([from_hist, from_lake]).sort_index()
    return cand, succ


def _classify_bucket(
    cand: pd.DataFrame, current: pd.DataFrame, base: Base
) -> tuple[pd.DataFrame, pd.Series]:
    cand, succ = _successors(cand, current, base.key)
    old = cand.drop(columns=[c for c in _AUX if c in cand.columns])
    new = succ.drop(columns=[c for c in _AUX if c in succ.columns])
    return cand, noise.format_only(old, new, base)


def _write_archive(
    store: ObjectStore, rows: pd.DataFrame, year: str, bucket: int, base: Base
) -> None:
    """Escribe versiones de formato en su archivo, por día de detección original."""
    rows = rows.assign(**{history.COL_MOTIVO: history.MOTIVO_FORMATO})
    for day, group in rows.groupby(rows["detectado"].astype(str)):
        name = f"{history.file_stem(base)}-migrado-{year}-{bucket}.parquet"
        key = f"{base.format_history_prefix}/detectado={day}/{name}"
        history.write_part(
            store, key, group.drop(columns=list(_AUX)).reset_index(drop=True)
        )


def _classify_year(
    con: duckdb.DuckDBPyConnection,
    store: ObjectStore,
    year: str,
    base: Base,
    apply: bool,
) -> pd.DataFrame:
    """Clasifica las versiones de un año; devuelve la identidad de las de formato."""
    total = con.execute("SELECT count(*) FROM h WHERE year = ?", [year]).fetchone()
    buckets = max(1, math.ceil((total[0] if total else 0) / BUCKET_ROWS))
    current = lake.read_partition(store, f"year={year}", base)
    current = current if current is not None else pd.DataFrame(columns=[base.key])
    moved: list[pd.DataFrame] = []
    for b in range(buckets):
        cand = con.execute(
            f"SELECT * FROM h WHERE year = ? AND hash({base.key}) % ? = ?",
            [year, buckets, b],
        ).df()
        if cand.empty:
            continue
        sub = current[current[base.key].astype(str).isin(set(cand[base.key]))]
        cand, is_format = _classify_bucket(cand, sub, base)
        fmt = cand[is_format.to_numpy()]
        if apply and not fmt.empty:
            _write_archive(store, fmt, year, b, base)
        moved.append(fmt[["_archivo", history.COL_HASH, "detectado"]])
    logger.info("year=%s: %d versiones revisadas", year, total[0] if total else 0)
    return pd.concat(moved, ignore_index=True) if moved else pd.DataFrame()


def _rewrite_history(
    con: duckdb.DuckDBPyConnection,
    store: ObjectStore,
    root: Path,
    keys: list[str],
    moved: pd.DataFrame,
) -> None:
    """Reescribe cada archivo de historial sin las versiones movidas (verificado).

    Primero prepara y verifica todos los archivos en local; sólo si cada uno
    cuadra (antes = después + movidas) y el total quitado es igual al total
    movido, los sube. Una ruta mal emparejada no puede pasar en silencio.
    """
    con.register("movidas", moved)
    ready: list[tuple[str, Path]] = []
    removed_total = 0
    for key in keys:
        path = (root / key).as_posix()
        out = root / "_reescritos" / key
        out.parent.mkdir(parents=True, exist_ok=True)
        con.execute(
            f"COPY (SELECT * FROM '{path}' t WHERE NOT EXISTS ("
            f"SELECT 1 FROM movidas m WHERE m._archivo = '{path}' "
            f"AND m.{history.COL_HASH} = t.{history.COL_HASH} "
            f"AND t.{history.COL_MOTIVO} = '{history.MOTIVO_VERSION}'"
            f")) TO '{out.as_posix()}' (FORMAT parquet, COMPRESSION snappy)"
        )
        n_before = _count_rows(con, path)
        n_after = _count_rows(con, out.as_posix())
        gone = int((moved["_archivo"] == path).sum())
        if n_before != n_after + gone:
            raise RuntimeError(f"{key}: {n_before} filas != {n_after} + {gone} movidas")
        removed_total += gone
        ready.append((key, out))
        logger.info("%s: %d -> %d filas (%d a formato)", key, n_before, n_after, gone)
    if removed_total != len(moved):
        raise RuntimeError(
            f"Se quitarían {removed_total} filas pero se movieron {len(moved)}; "
            "no se reescribe nada"
        )
    for key, out in ready:
        store.put_bytes(key, out.read_bytes())


def _count_rows(con: duckdb.DuckDBPyConnection, path: str) -> int:
    row = con.execute(f"SELECT count(*) FROM '{path}'").fetchone()
    return int(row[0]) if row else 0


def _backup(store: ObjectStore, keys: list[str]) -> str:
    prefix = f"backup/{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}"
    for key in keys:
        store.copy(key, f"{prefix}/{key}")
    logger.info("Respaldo de %d archivos de historial en %s/", len(keys), prefix)
    return prefix


def separate_format(
    store: ObjectStore,
    *,
    apply: bool = False,
    base: Base = CONTRATOS,
    since: str = DEFAULT_SINCE,
    until: str | None = None,
) -> SeparateReport:
    """Separa del historial las versiones de sólo formato (sin ``apply``, informa)."""
    if base.grouped:
        raise ValueError(f"{base.name}: la separación no aplica a bases agrupadas")
    report = SeparateReport(applied=apply)
    keys = history_files(store, base, since, until)
    if not keys:
        return report
    with tempfile.TemporaryDirectory(prefix="secop-separar-") as tmp:
        root = Path(tmp)
        _download(store, keys, root)
        con = duckdb.connect(database=":memory:")
        try:
            _history_view(con, root, base)
            if apply:
                report.backup_prefix = _backup(store, keys)
            moved = _classify_all(con, store, base, apply)
            _fill_report(con, moved, report)
            if apply and not moved.empty:
                _rewrite_history(con, store, root, keys, moved)
        finally:
            con.close()
    return report


def _classify_all(
    con: duckdb.DuckDBPyConnection, store: ObjectStore, base: Base, apply: bool
) -> pd.DataFrame:
    years = [
        r[0] for r in con.execute("SELECT DISTINCT year FROM h ORDER BY 1").fetchall()
    ]
    parts = [_classify_year(con, store, str(y), base, apply) for y in years]
    parts = [p for p in parts if not p.empty]
    return (
        pd.concat(parts, ignore_index=True)
        if parts
        else pd.DataFrame(columns=["_archivo", history.COL_HASH, "detectado"])
    )


def _fill_report(
    con: duckdb.DuckDBPyConnection, moved: pd.DataFrame, report: SeparateReport
) -> None:
    totals = con.execute(
        "SELECT CAST(detectado AS VARCHAR), count(*) FROM h GROUP BY 1 ORDER BY 1"
    ).fetchall()
    fmt = moved["detectado"].astype(str).value_counts() if not moved.empty else {}
    for day, n in totals:
        report.by_day[str(day)] = (int(n), int(fmt.get(str(day), 0)))
