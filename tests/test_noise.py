"""Pruebas de secop.noise (versiones que sólo difieren por formato del origen)."""

from __future__ import annotations

import pandas as pd
import pytest

from secop import noise
from secop.bases import CONTRATOS

_AMBIENTAL = CONTRATOS.bulk_filled_columns[0]


def _classify(
    col: str, old: list[object], new: list[object], dtype: str | None = None
) -> list[bool]:
    a = pd.DataFrame({"id_contrato": [f"C{i}" for i in range(len(old))], col: old})
    b = pd.DataFrame({"id_contrato": [f"C{i}" for i in range(len(new))], col: new})
    if dtype:
        a[col] = a[col].astype(dtype)
        b[col] = b[col].astype(dtype)
    return noise.format_only(a, b, CONTRATOS).tolist()


def test_time_added_on_the_same_day_is_format() -> None:
    out = _classify(
        "ultima_actualizacion",
        ["2017-01-11 00:00:00", "2017-01-11 00:00:00", None],
        ["2017-01-11 17:12:27.589", "2017-01-12 00:00:00", None],
        "datetime64[ns]",
    )
    assert out == [True, False, True]


def test_rounding_below_one_is_format() -> None:
    out = _classify(
        "valor_del_contrato", [100.0, 100.0, None], [100.4, 1100.0, 5.0], "float64"
    )
    assert out == [True, False, False]


def test_bulk_filled_column_from_empty_is_format() -> None:
    out = _classify(_AMBIENTAL, [None, "Si", "Si"], ["No definido", "No", "Si"])
    assert out == [True, False, True]


def test_relabeled_to_null_is_format_but_not_the_reverse() -> None:
    out = _classify("documentos_tipo", [False, None, True], [None, True, False])
    assert out == [True, False, False]


def test_real_change_is_not_format_even_with_format_noise() -> None:
    old = pd.DataFrame(
        {
            "id_contrato": ["A", "B"],
            "fecha_de_firma": pd.to_datetime(["2024-05-21", "2024-05-21"]),
            "nombre_entidad": ["ALCALDIA", "ALCALDIA"],
            _AMBIENTAL: [None, None],
        }
    )
    new = old.copy()
    new["fecha_de_firma"] = pd.to_datetime(["2024-05-21 10:57", "2024-05-21 10:57"])
    new[_AMBIENTAL] = "No definido"
    new.loc[1, "nombre_entidad"] = "ALCALDIA MAYOR"  # cambio de fondo
    assert noise.format_only(old, new, CONTRATOS).tolist() == [True, False]


def test_history_and_partition_columns_are_ignored() -> None:
    old = pd.DataFrame(
        {"id_contrato": ["A"], "year": ["2024"], "historial_hash": ["1"]}
    )
    new = pd.DataFrame(
        {"id_contrato": ["A"], "year": ["2025"], "historial_hash": ["2"]}
    )
    assert noise.format_only(old, new, CONTRATOS).tolist() == [True]


@pytest.mark.parametrize(
    ("a", "b", "expected"),
    [
        (["x", None], ["x", None], [True, True]),
        (["1"], [1], [True]),  # dtypes distintos: compara como texto
        (["x"], ["y"], [False]),
    ],
)
def test_equal_is_null_safe_across_dtypes(
    a: list[object], b: list[object], expected: list[bool]
) -> None:
    assert noise.equal(pd.Series(a), pd.Series(b)).tolist() == expected
