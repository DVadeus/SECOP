"""Pruebas de secop.review (revisión completa mensual) con el origen simulado."""

from __future__ import annotations

import io
from datetime import UTC, datetime
from typing import Any

import pandas as pd
import pytest

from secop import lake, review
from secop.bases import INTERADMINISTRATIVOS
from secop.budget import Budget
from secop.config import RUN_MARKER_KEY
from secop.extract import SourceReloadedError
from secop.state import load_state, save_state
from secop.storage.local import LocalStore
from secop.transform import to_dataframe

Record = dict[str, Any]
_DEC = datetime(2026, 12, 9, tzinfo=UTC)
_JAN = datetime(2027, 1, 4, tzinfo=UTC)


def _rec(
    id_contrato: str, inicio: str | None, ua: str | None, nombre: str = "X"
) -> Record:
    raw = {
        "id_contrato": id_contrato,
        "fecha_de_inicio_del_contrato": inicio,
        "ultima_actualizacion": ua,
        "nombre_entidad": nombre,
    }
    return {k: v for k, v in raw.items() if v is not None}


def _unit_of(where: str) -> str:
    """Unidad (``AAAA-MM`` o ``cola``) a partir del ``$where`` que arma la revisión."""
    return review.TAIL_UNIT if "IS NULL" in where else where.split(">= '")[1][:7]


class _Source:
    """Origen por unidad; registra qué unidades se pidieron."""

    def __init__(self, by_unit: dict[str, list[Record]]) -> None:
        self.by_unit = by_unit
        self.calls: list[str] = []
        self.reload_on: set[str] = set()

    def __call__(self, where: str, **_kwargs: object) -> list[Record]:
        unit = _unit_of(where)
        self.calls.append(unit)
        if unit in self.reload_on:
            raise SourceReloadedError("recarga")
        return self.by_unit.get(unit, [])


def _setup(store: LocalStore, monkeypatch: pytest.MonkeyPatch) -> _Source:
    lake.write_new_partition(
        store,
        "year=2024",
        to_dataframe(
            [
                _rec("A", "2024-03-05T00:00:00", "2024-04-01T10:00:00"),
                _rec("B", "2024-03-09T00:00:00", "2024-04-02T10:00:00"),
            ]
        ),
    )
    lake.write_new_partition(
        store, lake.UNKNOWN_PARTITION, to_dataframe([_rec("U", None, None)])
    )
    source = _Source(
        {
            "2024-03": [
                # A cambió sin nueva fecha de actualización; B sigue igual.
                _rec("A", "2024-03-05T00:00:00", "2024-04-01T10:00:00", nombre="Y"),
                _rec("B", "2024-03-09T00:00:00", "2024-04-02T10:00:00"),
            ],
            "2025-07": [_rec("C", "2025-07-01T00:00:00", "2025-07-02T00:00:00")],
            review.TAIL_UNIT: [_rec("U", None, None)],
        }
    )
    monkeypatch.setattr(review, "fetch_where_checked", source)
    return source


def _history(store: LocalStore) -> pd.DataFrame:
    keys = store.list_keys("raw/contratos_historial/")
    return pd.concat(pd.read_parquet(io.BytesIO(store.get_bytes(k))) for k in keys)


def test_cycle_units_and_pick_cycle() -> None:
    units = review.cycle_units("2026-12", start_year=2025)
    assert units[0] == "2025-01" and units[-2:] == ["2026-12", "cola"]
    assert len(units) == 25
    assert review.pick_cycle({}, _DEC) == ("2026-12", [])
    done = {"ciclo": "2026-12", "hechos": ["2018-01"], "completa": False}
    assert review.pick_cycle(done, _JAN) == ("2026-12", ["2018-01"])  # continúa
    complete = {**done, "completa": True}
    assert review.pick_cycle(complete, _DEC) is None
    assert review.pick_cycle(complete, _JAN) == ("2027-01", [])


def test_review_records_hidden_changes_and_completes_the_cycle(
    store: LocalStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _setup(store, monkeypatch)
    state = load_state(store)
    state.pendientes = 7  # del último incremental: la revisión no lo toca
    save_state(store, state)

    report = review.review(store, now=_DEC)

    assert report.complete and report.cycle == "2026-12"
    assert len(source.calls) == report.total_units == len(review.cycle_units("2026-12"))
    hist = _history(store)
    assert hist["id_contrato"].tolist() == ["A"]
    assert hist["historial_motivo"].tolist() == ["cambio_sin_fecha"]
    assert hist["nombre_entidad"].tolist() == ["X"]
    current = lake.read_partition(store, "year=2024")
    assert current is not None
    assert current.set_index("id_contrato")["nombre_entidad"].to_dict() == {
        "A": "Y",
        "B": "X",
    }
    assert report.result.contracts_written == 2  # A actualizado y C nuevo
    assert set(report.result.partitions) == {"year=2024", "year=2025"}  # unknown igual
    after = load_state(store)
    assert after.revision["completa"] and after.pendientes == 7
    assert not store.exists(RUN_MARKER_KEY)

    # Mismo mes: no hace nada. Mes siguiente: ciclo nuevo.
    n = len(source.calls)
    assert review.review(store, now=_DEC).already_complete
    assert len(source.calls) == n
    assert review.review(store, now=_JAN).cycle == "2027-01"


def test_review_discards_format_only_versions(
    store: LocalStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _setup(store, monkeypatch)
    # B sólo cambió la hora del mismo día: formato del origen, no se guarda.
    source.by_unit["2024-03"][1] = _rec(
        "B", "2024-03-09T00:00:00", "2024-04-02T10:57:09"
    )

    report = review.review(store, now=_DEC)

    assert report.result.format_discarded == 1
    assert _history(store)["id_contrato"].tolist() == ["A"]
    current = lake.read_partition(store, "year=2024")
    assert current is not None
    ua = current.set_index("id_contrato")["ultima_actualizacion"].astype(str)
    assert ua["B"].endswith("10:57:09")  # el lake queda con la versión del origen


def test_review_with_budget_stops_clean_and_continues(
    store: LocalStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _setup(store, monkeypatch)
    answers = iter([True] * 4)
    monkeypatch.setattr(Budget, "can_fetch_more", lambda _self: next(answers, False))

    first = review.review(store, now=_DEC, max_minutes=90)

    # Primer trimestre de 2018 aplicado y 2018-04 aplicado solo; se detuvo.
    assert first.reviewed == ["2018-01", "2018-02", "2018-03", "2018-04"]
    assert not first.complete and first.done_units == 4
    assert load_state(store).revision["hechos"] == first.reviewed
    assert not store.exists(RUN_MARKER_KEY)

    monkeypatch.setattr(Budget, "can_fetch_more", lambda _self: True)
    second = review.review(store, now=_JAN, max_minutes=90)  # cambió el mes
    assert second.cycle == "2026-12"  # el ciclo incompleto continúa
    assert second.complete and second.reviewed[0] == "2018-05"
    assert source.calls.count("2018-01") == 1


def test_unit_whose_download_sees_a_reload_stays_pending(
    store: LocalStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _setup(store, monkeypatch)
    source.reload_on = {"2025-07"}

    first = review.review(store, now=_DEC)

    assert first.reloaded == ["2025-07"]
    assert source.calls.count("2025-07") == 1 + review.RELOAD_RETRIES
    assert not first.complete and "2025-07" not in load_state(store).revision["hechos"]
    assert lake.read_partition(store, "year=2025") is None  # no se aplicó a medias

    source.reload_on = set()
    second = review.review(store, now=_DEC)
    assert second.reviewed == ["2025-07"] and second.complete
    year_2025 = lake.read_partition(store, "year=2025")
    assert year_2025 is not None and year_2025["id_contrato"].tolist() == ["C"]


def test_review_rejects_bases_that_are_already_compared_in_full(
    store: LocalStore,
) -> None:
    with pytest.raises(ValueError, match="completa"):
        review.review(store, INTERADMINISTRATIVOS)
