"""Acopio en disco local de los lotes descargados, agrupados por partición destino.

El incremental descarga en lotes de miles de ids. Antes, cada lote reescribía
todas las particiones que tocaba (``year=2025`` pesa ~380 MB): con 12 lotes, 12
reescrituras de cada partición grande. Ahora los lotes se acopian aquí (un
Parquet por lote y partición) y al final se aplica una sola vez por partición.
El directorio es temporal y se borra al salir del ``with``.
"""

from __future__ import annotations

import logging
import tempfile
from pathlib import Path
from types import TracebackType

import pandas as pd

logger = logging.getLogger(__name__)

_LOST_DATE = "_fecha_eliminada"


class Spool:
    """Filas por partición destino, en archivos Parquet temporales."""

    def __init__(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="secop-spool-")
        self.root = Path(self._tmp.name)
        self._seq = 0
        #: Ids con versión fechada en lo acopiado (para sacar sus copias de unknown).
        self.dated_ids: set[str] = set()

    def _write(self, folder: str, rows: pd.DataFrame) -> None:
        if rows.empty:
            return
        target = self.root / folder
        target.mkdir(parents=True, exist_ok=True)
        self._seq += 1
        rows.reset_index(drop=True).to_parquet(target / f"{self._seq:06d}.parquet")

    def add(self, partition: str, rows: pd.DataFrame) -> None:
        """Acopia ``rows`` para escribirlas en ``partition``."""
        self._write(partition, rows)

    def add_lost_date(self, rows: pd.DataFrame) -> None:
        """Acopia versiones sin fecha de contratos que sí la tienen (van al historial)."""
        self._write(_LOST_DATE, rows)

    def partitions(self) -> list[str]:
        return sorted(
            p.name for p in self.root.iterdir() if p.is_dir() and p.name != _LOST_DATE
        )

    def read(self, partition: str) -> pd.DataFrame:
        files = sorted((self.root / partition).glob("*.parquet"))
        if not files:
            return pd.DataFrame()
        return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)

    def read_lost_date(self) -> pd.DataFrame:
        return self.read(_LOST_DATE)

    def __enter__(self) -> Spool:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        del exc_type, exc, tb
        self._tmp.cleanup()
