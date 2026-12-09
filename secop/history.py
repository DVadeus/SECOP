"""Historial de versiones reemplazadas de los contratos.

El lake principal guarda la versión vigente de cada ``id_contrato``. Cuando una
versión es reemplazada por otra con contenido distinto, la anterior no se
pierde: se guarda aquí, en ``raw/contratos_historial/detectado=YYYY-MM-DD/``,
con el motivo, la partición de origen (columna ``year``) y la hora de
detección. El historial es sólo de anexión: nunca se borran filas.

Cada anexo escribe un archivo nuevo (``<stem>-<hora>-<año>-<motivo>.parquet``)
en la carpeta del día; nunca se lee ni se reescribe el historial existente
(antes se reescribía el archivo del día en cada anexo: hasta 221 MB, cientos de
veces por corrida). Las vistas de consulta muestran cada versión (hash,
partición, motivo) una sola vez, así que un reintento no la duplica.
"""

from __future__ import annotations

import io
import logging
from datetime import UTC, datetime

import pandas as pd

from secop.bases import CONTRATOS, Base
from secop.storage.base import ObjectStore

logger = logging.getLogger(__name__)

#: Otra versión del mismo contrato, en la misma partición, la reemplazó.
MOTIVO_VERSION = "version_reemplazada"
#: Estaba en year=unknown y llegó una versión con fecha de inicio: se movió.
MOTIVO_FECHA_COMPLETADA = "fecha_completada"
#: El origen quitó la fecha de inicio a un contrato que ya la tenía en el lake;
#: la versión con fecha se conserva y la nueva (sin fecha) queda aquí.
MOTIVO_FECHA_ELIMINADA = "fecha_eliminada_en_origen"
#: La versión reemplazada sólo difería por formato del origen (``secop.noise``);
#: va al archivo aparte ``Base.format_history_prefix``, no al historial.
MOTIVO_FORMATO = "cambio_formato_origen"
#: La revisión completa mensual encontró un cambio real que el origen hizo sin
#: actualizar su columna de versión (``ultima_actualizacion`` igual).
MOTIVO_SIN_FECHA = "cambio_sin_fecha"

COL_MOTIVO = "historial_motivo"
COL_DETECTADO = "historial_detectado_utc"
COL_HASH = "historial_hash"
COL_YEAR = "year"
#: Identidad de una versión en el historial (las vistas la muestran una vez).
DEDUP_KEY = [COL_HASH, COL_YEAR, COL_MOTIVO]


def file_stem(base: Base) -> str:
    """Prefijo de los archivos de ``base`` (``data``, ``interadministrativos``)."""
    return base.data_file.removesuffix(".parquet")


def history_key(detected_at: datetime, base: Base = CONTRATOS) -> str:
    """Archivo único del día del formato anterior (sólo lectura de lo ya escrito)."""
    day = detected_at.astimezone(UTC).date().isoformat()
    return f"{base.history_prefix}/detectado={day}/{base.data_file}"


def part_key(
    detected_at: datetime,
    partition: str,
    motivo: str,
    base: Base = CONTRATOS,
    *,
    archive: bool = False,
) -> str:
    """Clave de un archivo nuevo de historial (sin ``=`` en el nombre: Hive).

    Con ``archive`` va al archivo de cambios de formato del origen.
    """
    day = detected_at.astimezone(UTC).date().isoformat()
    stamp = datetime.now(UTC).strftime("%H%M%S%f")
    year = partition.removeprefix("year=")
    name = f"{file_stem(base)}-{stamp}-{year}-{motivo}.parquet"
    prefix = base.format_history_prefix if archive else base.history_prefix
    return f"{prefix}/detectado={day}/{name}"


def history_glob_suffix(base: Base = CONTRATOS) -> str:
    """Patrón de los archivos de historial de ``base`` bajo su prefijo."""
    return f"detectado=*/{file_stem(base)}*.parquet"


def content_hash(df: pd.DataFrame) -> pd.Series:
    """Hash por fila del contenido, independiente del orden de columnas.

    Las columnas de texto se normalizan a ``string`` para que ``None`` (leído de
    Parquet) y ``NaN`` (recién transformado) cuenten como el mismo nulo.
    """
    cols = sorted(c for c in df.columns if not str(c).startswith("historial_"))
    normalized = df[cols].copy()
    for col in cols:
        if normalized[col].dtype == object:
            normalized[col] = normalized[col].astype("string")
    return pd.util.hash_pandas_object(normalized, index=False)


def prepare(
    rows: pd.DataFrame, *, partition: str, motivo: str, detected_at: datetime
) -> pd.DataFrame:
    """Filas con las columnas del historial (hash, partición, motivo, detección)."""
    batch = rows.copy()
    batch[COL_HASH] = content_hash(batch).astype("string")
    batch[COL_YEAR] = partition.removeprefix("year=")
    batch[COL_MOTIVO] = motivo
    batch[COL_DETECTADO] = pd.Timestamp(detected_at.astimezone(UTC)).tz_localize(None)
    return batch.drop_duplicates(subset=DEDUP_KEY, keep="first").reset_index(drop=True)


def write_part(store: ObjectStore, key: str, rows: pd.DataFrame) -> None:
    buffer = io.BytesIO()
    rows.to_parquet(buffer, index=False, compression="snappy")
    store.put_bytes(key, buffer.getvalue())


def append(
    store: ObjectStore,
    rows: pd.DataFrame,
    *,
    partition: str,
    motivo: str,
    detected_at: datetime | None = None,
    base: Base = CONTRATOS,
    archive: bool = False,
) -> int:
    """Anexa ``rows`` al historial en un archivo nuevo. Devuelve cuántas filas escribió.

    No lee ni reescribe lo ya registrado. Si un reintento vuelve a anexar la
    misma versión, las vistas la muestran una sola vez (``DEDUP_KEY``). Con
    ``archive`` las escribe en el archivo de cambios de formato del origen.
    """
    if rows.empty:
        return 0
    detected_at = detected_at or datetime.now(UTC)
    batch = prepare(rows, partition=partition, motivo=motivo, detected_at=detected_at)
    key = part_key(detected_at, partition, motivo, base, archive=archive)
    write_part(store, key, batch)
    logger.info(
        "Historial %s: +%d versiones (%s, %s)", key, len(batch), partition, motivo
    )
    return len(batch)
