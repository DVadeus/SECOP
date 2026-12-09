"""Pruebas de secop.separate (migración única del ruido de formato del historial)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pandas as pd

from secop import history, lake
from secop.query import QueryEngine
from secop.separate import separate_format
from secop.storage.local import LocalStore
from secop.transform import to_dataframe

_DAY1 = datetime(2026, 10, 26, 8, tzinfo=UTC)
_DAY2 = datetime(2026, 11, 2, 8, tzinfo=UTC)
_BEFORE = datetime(2026, 10, 19, 8, tzinfo=UTC)


def _rec(id_contrato: str, ua: str, valor: str) -> dict[str, Any]:
    return {
        "id_contrato": id_contrato,
        "fecha_de_inicio_del_contrato": "2024-03-01T00:00:00.000",
        "ultima_actualizacion": ua,
        "valor_del_contrato": valor,
    }


def _append(
    store: LocalStore,
    records: list[dict[str, Any]],
    at: datetime,
    motivo: str = history.MOTIVO_VERSION,
) -> None:
    history.append(
        store,
        to_dataframe(records),
        partition="year=2024",
        motivo=motivo,
        detected_at=at,
    )


def _seed(store: LocalStore) -> None:
    """A: sólo formato. B: cambio real. C: formato y luego cambio real."""
    midnight, with_time = "2024-04-01T00:00:00.000", "2024-04-01T10:57:09.589"
    lake.write_new_partition(
        store,
        "year=2024",
        to_dataframe(
            [
                _rec("A", with_time, "1"),
                _rec("B", with_time, "999"),
                _rec("C", "2024-06-01T00:00:00.000", "5"),
            ]
        ),
    )
    _append(store, [_rec("A", midnight, "1"), _rec("B", midnight, "100")], _DAY1)
    _append(store, [_rec("C", midnight, "1")], _DAY1)
    _append(store, [_rec("C", with_time, "1")], _DAY2)
    # Fuera del periodo, u otro motivo: no se tocan.
    _append(store, [_rec("A", "2023-01-01T00:00:00.000", "7")], _BEFORE)
    _append(store, [_rec("Z", midnight, "3")], _DAY1, history.MOTIVO_FECHA_COMPLETADA)


def _view(store: LocalStore, name: str) -> pd.DataFrame:
    with QueryEngine.from_source("local", path=store.root) as qe:
        return qe.run(
            f"SELECT id_contrato, valor_del_contrato AS valor, historial_motivo "
            f"FROM {name} ORDER BY 1, 2"
        )


def test_report_classifies_without_writing(store: LocalStore) -> None:
    _seed(store)
    before = {k: store.get_bytes(k) for k in store.list_keys("")}

    report = separate_format(store)

    assert not report.applied and report.backup_prefix is None
    # 26-oct: A (formato), B (real), C v1 (formato: su sucesora es C v2).
    # 2-nov: C v2 (real: su sucesora es la vigente con otro valor).
    assert report.by_day == {"2026-10-26": (3, 2), "2026-11-02": (1, 0)}
    assert {k: store.get_bytes(k) for k in store.list_keys("")} == before


def test_apply_moves_format_versions_with_backup_and_matching_counts(
    store: LocalStore,
) -> None:
    _seed(store)
    hist_before = _view(store, "contratos_historial")

    report = separate_format(store, apply=True)

    assert report.applied and report.format_only == 2
    assert report.backup_prefix is not None
    backups = store.list_keys(f"{report.backup_prefix}/")
    assert backups and all("contratos_historial/detectado=" in k for k in backups)

    hist = _view(store, "contratos_historial")
    fmt = _view(store, "contratos_historial_formato")
    assert len(hist) + len(fmt) == len(hist_before)  # nada se pierde
    assert fmt.values.tolist() == [
        ["A", 1.0, "cambio_formato_origen"],
        ["C", 1.0, "cambio_formato_origen"],
    ]
    assert hist.values.tolist() == [
        ["A", 7.0, "version_reemplazada"],  # anterior al periodo
        ["B", 100.0, "version_reemplazada"],
        ["C", 1.0, "version_reemplazada"],  # C v2: la siguiente cambió el valor
        ["Z", 3.0, "fecha_completada"],
    ]
    # Una segunda corrida ya no encuentra versiones de formato.
    assert separate_format(store, apply=True).format_only == 0
    assert len(_view(store, "contratos_historial")) == len(hist)
