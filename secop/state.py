"""Estado del ETL (watermark incremental) persistido en el object store.

Reemplaza a ``src/state.py``, que guardaba en disco local. Ahora vive junto a
los datos (``state/contratos.json`` en R2) para que el runner de GitHub Actions
sea sin estado.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any

from secop.bases import CONTRATOS, Base
from secop.config import DEFAULT_START_YEAR
from secop.storage.base import ObjectStore

logger = logging.getLogger(__name__)

_DEFAULT_WATERMARK = datetime(DEFAULT_START_YEAR, 1, 1, tzinfo=UTC)


@dataclass(slots=True)
class PipelineState:
    """Contenido de ``base.state_key`` (p.ej. ``state/contratos.json``)."""

    #: Mayor ``ultima_actualizacion`` del lake (informativo). ``None`` en bases sin
    #: columna de versión, donde un watermark no tiene sentido.
    ultima_actualizacion: str | None = _DEFAULT_WATERMARK.isoformat()
    last_run_utc: str | None = None
    row_counts: dict[str, int] = field(default_factory=dict)
    schema_version: str | None = None
    #: Ids que la última corrida dejó sin descargar por su presupuesto de tiempo.
    pendientes: int = 0
    #: Ids que la última corrida vio "actualizados" sólo por la hora del mismo día
    #: (muchos = posible cambio de formato del origen).
    actualizaciones_mismo_dia: int = 0
    #: Avance de la revisión completa mensual (``secop.review``): ``ciclo``
    #: (mes en que empezó, ``YYYY-MM``), ``hechos`` (unidades aplicadas) y
    #: ``completa``.
    revision: dict[str, Any] = field(default_factory=dict)

    @property
    def watermark(self) -> datetime | None:
        """``ultima_actualizacion`` como ``datetime`` con tz (``None`` si no aplica)."""
        if self.ultima_actualizacion is None:
            return None
        dt = datetime.fromisoformat(self.ultima_actualizacion)
        return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def load_state(store: ObjectStore, base: Base = CONTRATOS) -> PipelineState:
    """Carga el estado; devuelve el default si el objeto aún no existe."""
    try:
        raw = store.get_bytes(base.state_key)
    except KeyError:
        logger.info(
            "Sin estado previo en %s/%s; se usa el default",
            store.label,
            base.state_key,
        )
        return PipelineState()
    data = json.loads(raw.decode("utf-8"))
    known = {f for f in PipelineState.__dataclass_fields__}
    return PipelineState(**{k: v for k, v in data.items() if k in known})


def save_state(
    store: ObjectStore, state: PipelineState, base: Base = CONTRATOS
) -> None:
    """Persiste el estado (marca ``last_run_utc`` con la hora actual)."""
    state.last_run_utc = datetime.now(UTC).isoformat()
    payload = json.dumps(asdict(state), indent=2, ensure_ascii=False).encode("utf-8")
    store.put_bytes(base.state_key, payload)
    logger.info(
        "Estado de %s guardado (watermark: %s)",
        base.name,
        state.ultima_actualizacion or "no aplica",
    )
