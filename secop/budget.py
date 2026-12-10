"""Presupuesto de tiempo de una corrida del ETL.

Una corrida con presupuesto deja de descargar cuando se acerca al límite y
siempre termina limpia (índice, estado y manifest guardados, marca borrada);
lo que falta queda como ``pendientes`` y lo toma la corrida siguiente. Así el
workflow nunca llega al ``timeout`` de GitHub Actions, que mata el proceso a
medias (ver CLAUDE.md, corridas #8–#14).
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)

#: Minutos que se reservan para aplicar al lake lo ya descargado (reescribir
#: particiones e historial) antes de que se agote el presupuesto.
APPLY_RESERVE_MINUTES = 25.0


@dataclass(slots=True)
class Budget:
    """Tiempo disponible desde el inicio de la corrida (``None`` = sin límite)."""

    max_minutes: float | None = None
    reserve_minutes: float = APPLY_RESERVE_MINUTES
    started: float = field(default_factory=time.monotonic)

    def elapsed_minutes(self) -> float:
        return (time.monotonic() - self.started) / 60

    def can_fetch_more(self) -> bool:
        """``False`` cuando ya no queda tiempo para descargar y aun así aplicar."""
        if self.max_minutes is None:
            return True
        limit = max(self.max_minutes - self.reserve_minutes, 0.0)
        return self.elapsed_minutes() < limit

    def log_stop(self, pending: int, what: str = "ids") -> None:
        logger.warning(
            "Presupuesto de %.0f min: se detiene la descarga a los %.0f min; quedan "
            "%d %s para la próxima corrida",
            self.max_minutes or 0,
            self.elapsed_minutes(),
            pending,
            what,
        )
