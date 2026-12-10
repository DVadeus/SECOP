"""Pruebas de secop.history (historial de versiones reemplazadas)."""

from __future__ import annotations

import io
from datetime import UTC, datetime

import numpy as np
import pandas as pd

from secop import history
from secop.storage.local import LocalStore

_AT = datetime(2026, 10, 10, 12, 0, tzinfo=UTC)


def _read(store: LocalStore) -> pd.DataFrame:
    """Todos los archivos de historial del día (uno por anexo)."""
    keys = store.list_keys("raw/contratos_historial/detectado=2026-10-10/")
    return pd.concat(
        [pd.read_parquet(io.BytesIO(store.get_bytes(k))) for k in keys],
        ignore_index=True,
    )


def test_history_key_partitions_by_detection_day() -> None:
    assert (
        history.history_key(_AT)
        == "raw/contratos_historial/detectado=2026-10-10/data.parquet"
    )
    key = history.part_key(_AT, "year=2024", history.MOTIVO_VERSION)
    folder, name = key.rsplit("/", 1)
    assert folder == "raw/contratos_historial/detectado=2026-10-10"
    assert name.startswith("data-") and name.endswith(
        "-2024-version_reemplazada.parquet"
    )
    assert "=" not in name  # DuckDB no debe leerlo como partición Hive


def test_content_hash_treats_none_and_nan_as_same_null() -> None:
    a = pd.DataFrame({"id_contrato": ["A"], "x": pd.Series([None], dtype=object)})
    b = pd.DataFrame({"id_contrato": ["A"], "x": pd.Series([np.nan], dtype=object)})
    assert history.content_hash(a).iat[0] == history.content_hash(b).iat[0]


def test_content_hash_ignores_column_order_and_detects_changes() -> None:
    a = pd.DataFrame({"id_contrato": ["A"], "v": [1.0]})
    b = pd.DataFrame({"v": [1.0], "id_contrato": ["A"]})
    c = pd.DataFrame({"id_contrato": ["A"], "v": [2.0]})
    assert history.content_hash(a).iat[0] == history.content_hash(b).iat[0]
    assert history.content_hash(a).iat[0] != history.content_hash(c).iat[0]


def test_append_records_metadata(store: LocalStore) -> None:
    rows = pd.DataFrame({"id_contrato": ["A"], "valor_del_contrato": [100.0]})
    added = history.append(
        store,
        rows,
        partition="year=2024",
        motivo=history.MOTIVO_VERSION,
        detected_at=_AT,
    )
    assert added == 1
    out = _read(store)
    assert out.loc[0, history.COL_YEAR] == "2024"
    assert out.loc[0, history.COL_MOTIVO] == history.MOTIVO_VERSION
    assert out.loc[0, history.COL_DETECTADO] == pd.Timestamp("2026-10-10 12:00")


def test_append_never_rewrites_and_the_view_dedups_retries(store: LocalStore) -> None:
    """Cada anexo es un archivo nuevo; la vista muestra la versión una sola vez."""
    from secop.query import QueryEngine

    rows = pd.DataFrame({"id_contrato": ["A"], "valor_del_contrato": [100.0]})
    kwargs = {
        "partition": "year=2024",
        "motivo": history.MOTIVO_VERSION,
        "detected_at": _AT,
    }
    history.append(store, rows, **kwargs)
    first = store.list_keys("raw/contratos_historial")
    history.append(store, rows, **kwargs)  # reintento
    keys = store.list_keys("raw/contratos_historial")
    assert len(keys) == 2 and set(first) < set(keys)  # el primero no se tocó
    assert len(_read(store)) == 2
    with QueryEngine.from_source("local", path=store.root) as qe:
        assert len(qe.run("SELECT * FROM contratos_historial")) == 1


def test_append_keeps_every_distinct_version(store: LocalStore) -> None:
    for valor in (100.0, 200.0):
        history.append(
            store,
            pd.DataFrame({"id_contrato": ["A"], "valor_del_contrato": [valor]}),
            partition="year=2024",
            motivo=history.MOTIVO_VERSION,
            detected_at=_AT,
        )
    assert sorted(_read(store)["valor_del_contrato"]) == [100.0, 200.0]


def test_append_empty_writes_nothing(store: LocalStore) -> None:
    added = history.append(
        store,
        pd.DataFrame({"id_contrato": []}),
        partition="year=2024",
        motivo=history.MOTIVO_VERSION,
    )
    assert added == 0
    assert store.list_keys("raw/contratos_historial") == []


def test_views_ignore_backups_and_expose_the_format_archive(store: LocalStore) -> None:
    from secop import lake
    from secop.query import QueryEngine

    lake.write_new_partition(
        store, "year=2024", pd.DataFrame({"id_contrato": ["A"], "valor": [1.0]})
    )
    common = {"partition": "year=2024", "detected_at": _AT}
    history.append(
        store,
        pd.DataFrame({"id_contrato": ["A"], "valor": [0.0]}),
        motivo=history.MOTIVO_VERSION,
        **common,
    )
    history.append(
        store,
        pd.DataFrame({"id_contrato": ["A"], "valor": [0.5]}),
        motivo=history.MOTIVO_FORMATO,
        archive=True,
        **common,
    )
    # Respaldos con la misma estructura de carpetas: no deben aparecer.
    for key in store.list_keys("raw/"):
        store.copy(key, f"backup/20261210T000000Z/{key}")

    with QueryEngine.from_source("local", path=store.root) as qe:
        assert len(qe.run("SELECT * FROM contratos")) == 1
        hist = qe.run("SELECT * FROM contratos_historial")
        fmt = qe.run("SELECT * FROM contratos_historial_formato")
    assert hist["valor"].tolist() == [0.0]
    assert fmt["valor"].tolist() == [0.5]
    assert fmt[history.COL_MOTIVO].tolist() == [history.MOTIVO_FORMATO]
