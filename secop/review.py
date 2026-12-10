"""Revisión completa mensual del lake contra el origen.

El incremental (``secop.diff``) sólo baja los contratos cuya
``ultima_actualizacion`` cambió, pero el origen también cambia datos sin tocar
esa columna: en una muestra del 2026-12-09, el 18,6 % de las versiones
reemplazadas traía cambios de fondo (entidad, valores, supervisor) con la misma
fecha de actualización. Sólo se ven comparando el contenido.

Una vez al mes, la revisión baja el dataset completo por meses de la fecha de
partición (más la "cola": fechas nulas, previas o futuras) y lo fusiona con
``lake.upsert``, donde el hash de contenido decide qué cambió. Lo que cambió
sin nueva fecha va al historial con motivo ``cambio_sin_fecha``; las versiones
que sólo difieren por formato se descartan (``secop.noise``). Nunca borra
contratos.

Es reanudable: respeta un presupuesto de tiempo, aplica cada trimestre al
terminarlo y guarda el avance en el estado (``PipelineState.revision``). Un
ciclo incompleto sigue en la corrida siguiente; uno completo no se repite hasta
el mes siguiente.

Medido (2026-12-09): un mes de 2025 son ~97 mil filas y ~81 s de descarga; el
dataset completo, ~85 min. Con 90 min de presupuesto el ciclo toma 2 o 3
corridas semanales. Se aplica por trimestre y no por año para acotar la
memoria: un año completo de 2025 más su partición superaría varios GB.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from itertools import groupby
from typing import Any

import pandas as pd

from secop import history, pipeline
from secop.bases import CONTRATOS, STRATEGY_SNAPSHOT_DIFF, Base
from secop.budget import Budget
from secop.config import DEFAULT_START_YEAR
from secop.extract import SourceReloadedError, fetch_where_checked
from secop.spool import Spool
from secop.state import load_state, save_state
from secop.storage.base import ObjectStore
from secop.transform import to_dataframe

logger = logging.getLogger(__name__)

REVIEW_MODE = "revision"
#: Unidad con lo que queda fuera de los meses: fechas nulas, previas o futuras.
TAIL_UNIT = "cola"
#: Reintentos inmediatos de una unidad si el origen se recarga en su descarga.
RELOAD_RETRIES = 1
#: Meses que se descargan y aplican juntos (acota la memoria de cada fusión).
MONTHS_PER_APPLY = 3


@dataclass(slots=True)
class ReviewReport:
    """Avance de la revisión tras una corrida."""

    cycle: str | None = None
    total_units: int = 0
    done_units: int = 0
    #: ``True`` si el ciclo del mes ya estaba completo y no se hizo nada.
    already_complete: bool = False
    #: Unidades (``AAAA-MM`` o ``cola``) revisadas y aplicadas en esta corrida.
    reviewed: list[str] = field(default_factory=list)
    #: Unidades descartadas porque el origen se recargó durante su descarga.
    reloaded: list[str] = field(default_factory=list)
    result: pipeline.RunResult = field(
        default_factory=lambda: pipeline.RunResult(mode=REVIEW_MODE)
    )

    @property
    def complete(self) -> bool:
        return self.total_units > 0 and self.done_units == self.total_units


@dataclass(slots=True)
class _Run:
    store: ObjectStore
    base: Base
    cycle: str
    budget: Budget
    detected_at: datetime
    report: ReviewReport


def cycle_units(cycle: str, start_year: int = DEFAULT_START_YEAR) -> list[str]:
    """Unidades de un ciclo: cada mes de ``start_year`` al año del ciclo, y la cola."""
    last_year = int(cycle[:4])
    months = [
        f"{year:04d}-{month:02d}"
        for year in range(start_year, last_year + 1)
        for month in range(1, 13)
    ]
    return [*months, TAIL_UNIT]


def pick_cycle(progress: dict[str, Any], now: datetime) -> tuple[str, list[str]] | None:
    """Ciclo a trabajar y sus unidades hechas; ``None`` si el del mes ya terminó.

    Un ciclo incompleto continúa aunque haya cambiado el mes.
    """
    month = now.astimezone(UTC).strftime("%Y-%m")
    cycle = progress.get("ciclo")
    if cycle and not progress.get("completa"):
        return str(cycle), [str(u) for u in progress.get("hechos", [])]
    if cycle == month:
        return None
    return month, []


def _unit_where(unit: str, cycle: str, base: Base) -> str:
    if unit == TAIL_UNIT:
        return pipeline.tail_where(DEFAULT_START_YEAR, int(cycle[:4]), base)
    year, month = unit.split("-")
    return pipeline.month_where(int(year), int(month), base)


def _apply_group(unit: str) -> str:
    """Grupo de unidades que se aplican juntas: un trimestre de un año, o la cola.

    Cada grupo reescribe la partición de su año una vez.
    """
    if unit == TAIL_UNIT:
        return TAIL_UNIT
    year, month = unit.split("-")
    return f"{year}-T{(int(month) - 1) // MONTHS_PER_APPLY + 1}"


def _fetch_unit(unit: str, cycle: str, base: Base) -> pd.DataFrame | None:
    """Filas de la unidad, o ``None`` si el origen se recargó en cada intento."""
    where = _unit_where(unit, cycle, base)
    for attempt in range(1, RELOAD_RETRIES + 2):
        try:
            return to_dataframe(fetch_where_checked(where, base=base), base)
        except SourceReloadedError as exc:
            logger.warning("Revisión %s, intento %d: %s", unit, attempt, exc)
    return None


def _review_group(
    run: _Run, idx: pd.DataFrame, units: list[str]
) -> tuple[pd.DataFrame, bool]:
    """Revisa las unidades de una partición y las aplica juntas.

    Devuelve ``(índice, presupuesto agotado)``. Lo descargado antes de agotarse
    el presupuesto se aplica igual: esas unidades quedan hechas.
    """
    staged: list[str] = []
    exhausted = False
    with Spool() as spool:
        for unit in units:
            if not run.budget.can_fetch_more():
                exhausted = True
                break
            df = _fetch_unit(unit, run.cycle, run.base)
            if df is None:
                run.report.reloaded.append(unit)
                continue
            pipeline.stage_batch(spool, idx, df, run.base)
            staged.append(unit)
            logger.info("Revisión %s: %d filas", unit, len(df))
        if staged:
            idx, written, applied = pipeline.apply_spool(
                run.store,
                idx,
                spool,
                run.detected_at,
                run.base,
                hidden_motivo=history.MOTIVO_SIN_FECHA,
            )
            pipeline.record_result(run.report.result, written, applied)
    run.report.reviewed.extend(staged)
    return idx, exhausted


def _save_progress(
    store: ObjectStore, base: Base, cycle: str, done: list[str], units: list[str]
) -> None:
    state = load_state(store, base)
    state.revision = {
        "ciclo": cycle,
        "hechos": done,
        "completa": all(u in done for u in units),
    }
    save_state(store, state, base)


def review(
    store: ObjectStore,
    base: Base = CONTRATOS,
    *,
    max_minutes: float | None = None,
    now: datetime | None = None,
) -> ReviewReport:
    """Compara el dataset completo con el lake (una vez al mes). Nunca borra.

    Con ``max_minutes`` se detiene antes del límite, termina limpia y continúa
    en la corrida siguiente.
    """
    if base.strategy != STRATEGY_SNAPSHOT_DIFF:
        raise ValueError(
            f"{base.name} ya se compara completa en cada corrida ({base.strategy})"
        )
    budget = Budget(max_minutes)
    picked = pick_cycle(load_state(store, base).revision, now or datetime.now(UTC))
    if picked is None:
        logger.info("La revisión de %s de este mes ya está completa", base.name)
        return ReviewReport(already_complete=True)
    cycle, done = picked
    units = cycle_units(cycle)
    report = ReviewReport(cycle=cycle, total_units=len(units))
    idx = pipeline.begin_run(store, REVIEW_MODE, base)
    run = _Run(store, base, cycle, budget, datetime.now(UTC), report)
    pending = [u for u in units if u not in done]
    for _, group in groupby(pending, key=_apply_group):
        idx, exhausted = _review_group(run, idx, list(group))
        done = [u for u in units if u in done or u in report.reviewed]
        _save_progress(store, base, cycle, done, units)
        if exhausted:
            budget.log_stop(
                len(units) - len(done), "unidades (meses y cola) por revisar"
            )
            break
    report.done_units = len(done)
    pipeline.finish_run(store, idx, report.result, base)
    return report
