"""Clasifica versiones reemplazadas que sólo difieren por formato del origen.

Entre el 2026-10-19 y el 2026-10-26 datos.gov.co cambió el formato de
``jbjy-vk9h``: las fechas pasaron de ``00:00:00`` a fecha y hora, columnas
ambientales vacías se rellenaron en bloque y ``documentos_tipo`` "No" pasó a
"No definido". Eso hizo reemplazar ~3,77 M versiones, el 74 % sin ningún
cambio de fondo (ver CLAUDE.md). Una versión es "sólo formato" si, columna por
columna, cada diferencia con la versión que la reemplazó es de este tipo:

* fecha/hora del mismo día calendario (sólo ganó o cambió la hora);
* número con diferencia menor a 1 (redondeo);
* columna rellenada en bloque (``Base.bulk_filled_columns``) que estaba vacía;
* columna reetiquetada a nulo (``Base.relabeled_null_columns``).

Esas versiones no aportan información frente a la que las reemplazó, así que
no se guardan: ``lake._record_superseded`` las descarta y el historial queda
sólo con cambios de fondo. Hasta el 2026-12-10 iban a un archivo aparte; el
usuario decidió borrarlo y no guardarlas más por el costo de R2.
"""

from __future__ import annotations

import pandas as pd

from secop.bases import Base


def _comparable_columns(old: pd.DataFrame, new: pd.DataFrame) -> list[str]:
    return [
        c
        for c in old.columns
        if c in new.columns and c != "year" and not str(c).startswith("historial_")
    ]


def equal(a: pd.Series, b: pd.Series) -> pd.Series:
    """Igualdad nula-segura entre series que pueden venir con dtypes distintos."""
    both_na = a.isna() & b.isna()
    if pd.api.types.is_datetime64_any_dtype(a) and pd.api.types.is_datetime64_any_dtype(
        b
    ):
        eq = a.astype("datetime64[ns]") == b.astype("datetime64[ns]")
    elif pd.api.types.is_float_dtype(a) and pd.api.types.is_float_dtype(b):
        eq = a == b
    else:
        eq = a.astype("string") == b.astype("string")
    return pd.Series(eq, index=a.index).fillna(False).astype(bool) | both_na


def _tolerated(col: str, a: pd.Series, b: pd.Series, base: Base) -> pd.Series:
    """Diferencias de ``col`` que son sólo de formato."""
    if col in base.bulk_filled_columns:
        return a.isna()
    if col in base.relabeled_null_columns:
        return a.notna() & b.isna()
    if pd.api.types.is_datetime64_any_dtype(a) and pd.api.types.is_datetime64_any_dtype(
        b
    ):
        same_day = a.dt.normalize() == b.dt.normalize()
        return pd.Series(same_day, index=a.index).fillna(False).astype(bool)
    if pd.api.types.is_float_dtype(a) and pd.api.types.is_float_dtype(b):
        return ((a - b).abs() < 1).fillna(False).astype(bool)
    return pd.Series(False, index=a.index)


def format_only(old: pd.DataFrame, new: pd.DataFrame, base: Base) -> pd.Series:
    """Por fila (alineadas por posición): ``True`` si ``old`` y ``new`` sólo
    difieren por formato del origen."""
    o = old.reset_index(drop=True)
    n = new.reset_index(drop=True)
    ok = pd.Series(True, index=o.index)
    for col in _comparable_columns(o, n):
        a, b = o[col], n[col]
        ok &= equal(a, b) | _tolerated(col, a, b, base)
    return ok
