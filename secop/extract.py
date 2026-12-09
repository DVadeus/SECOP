"""Cliente de extracción de la API Socrata de datos.gov.co.

Migrado de ``src/extract.py``. Cambios: paginación estable con ``$order=:id``,
inyección de dependencias para testear, y uso de ``get_settings()``.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Iterable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pandas as pd
import requests

from secop.bases import CONTRATOS, Base
from secop.config import get_settings

logger = logging.getLogger(__name__)

MAX_RETRIES = 4
RETRY_BACKOFF_SECONDS = 2.0
REQUEST_TIMEOUT = 120

# Socrata exige un $order determinista para que $offset no salte ni repita filas
# entre páginas. ":id" es la fila-id interna del dataset, siempre presente.
STABLE_ORDER = ":id"

# Ids por petición en fetch_by_ids: acota el largo de la URL del "in (...)".
ID_BATCH_SIZE = 200

# Peticiones simultáneas en las descargas paralelas (foto ligera y por id). La
# descarga por id es ~1,15 s por petición: 590 mil ids eran ~57 min en serie.
FETCH_WORKERS = 4


def _headers() -> dict[str, str]:
    token = get_settings().app_token
    return {"X-App-Token": token} if token else {}


def _request_with_retry(
    url: str,
    params: dict[str, Any],
    session: requests.Session,
) -> requests.Response:
    last_exc: Exception | None = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = session.get(
                url, headers=_headers(), params=params, timeout=REQUEST_TIMEOUT
            )
            response.raise_for_status()
            return response
        except requests.RequestException as exc:
            last_exc = exc
            logger.warning("Intento %d/%d fallido: %s", attempt, MAX_RETRIES, exc)
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_BACKOFF_SECONDS * attempt)
    raise requests.RequestException(
        f"Fallo tras {MAX_RETRIES} intentos contra {url}"
    ) from last_exc


def iter_pages(
    where_clause: str,
    *,
    session: requests.Session | None = None,
    page_size: int | None = None,
    select: str | None = None,
    base: Base = CONTRATOS,
) -> Iterator[list[dict[str, Any]]]:
    """Itera páginas de registros crudos para una cláusula ``$where`` dada.

    ``select`` limita las columnas (``$select``) para descargas ligeras.
    """
    owns_session = session is None
    session = session or requests.Session()
    size = page_size or get_settings().socrata_page_size
    offset = 0
    downloaded = 0
    try:
        while True:
            params: dict[str, Any] = {
                "$where": where_clause,
                "$order": STABLE_ORDER,
                "$limit": size,
                "$offset": offset,
            }
            if select:
                params["$select"] = select
            page = _request_with_retry(base.resource_url, params, session).json()
            if not page:
                break
            downloaded += len(page)
            logger.info("Descargados %d registros (offset %d)", downloaded, offset)
            yield page
            if len(page) < size:
                break
            offset += size
    finally:
        if owns_session:
            session.close()


def fetch_data(
    where_clause: str,
    *,
    session: requests.Session | None = None,
    page_size: int | None = None,
    base: Base = CONTRATOS,
) -> list[dict[str, Any]]:
    """Descarga todos los registros que cumplen ``where_clause`` (materializado)."""
    records: list[dict[str, Any]] = []
    for page in iter_pages(
        where_clause, session=session, page_size=page_size, base=base
    ):
        records.extend(page)
    return records


# --------------------------------------------------------------------------- #
# Foto ligera del origen y descarga dirigida por id                           #
# --------------------------------------------------------------------------- #
class SourceReloadedError(RuntimeError):
    """El origen se recargó durante una descarga paginada (páginas inconsistentes)."""


def source_version(
    session: requests.Session | None = None, base: Base = CONTRATOS
) -> int | None:
    """Marca de recarga del dataset (``rowsUpdatedAt`` de la API de metadatos).

    datos.gov.co recarga el dataset completo a diario y ``:id`` cambia: si la
    marca cambia durante una paginación, el resultado no es fiable.
    """
    owns_session = session is None
    session = session or requests.Session()
    try:
        meta = _request_with_retry(base.metadata_url, {}, session).json()
    finally:
        if owns_session:
            session.close()
    value = meta.get("rowsUpdatedAt") if isinstance(meta, dict) else None
    return int(value) if value is not None else None


def fetch_snapshot(
    columns: Sequence[str],
    *,
    session: requests.Session | None = None,
    page_size: int | None = None,
    base: Base = CONTRATOS,
) -> pd.DataFrame:
    """Descarga ``columns`` de TODO el dataset (sin filas completas).

    Lanza :class:`SourceReloadedError` si el origen se recargó mientras tanto.
    """
    before = source_version(session, base)
    select = ", ".join(columns)
    if session is None:
        pages: Iterable[list[dict[str, Any]]] = fetch_pages_parallel(
            "1=1", select=select, page_size=page_size, base=base
        )
    else:
        pages = iter_pages(
            "1=1", session=session, page_size=page_size, select=select, base=base
        )
    frames = [pd.DataFrame(columns=list(columns))]
    frames += [pd.DataFrame.from_records(p, columns=list(columns)) for p in pages]
    _ensure_not_reloaded(before, source_version(session, base))
    return pd.concat(frames, ignore_index=True)


def _ensure_not_reloaded(before: int | None, after: int | None) -> None:
    if before != after:
        raise SourceReloadedError(
            f"El origen se recargó durante la descarga ({before} -> {after}); "
            "vuelve a ejecutar."
        )


def fetch_all_checked(
    *,
    session: requests.Session | None = None,
    page_size: int | None = None,
    base: Base = CONTRATOS,
) -> list[dict[str, Any]]:
    """Descarga TODAS las filas completas de ``base`` (datasets pequeños).

    Lanza :class:`SourceReloadedError` si el origen se recargó mientras tanto.
    """
    return fetch_where_checked("1=1", session=session, page_size=page_size, base=base)


def fetch_where_checked(
    where_clause: str,
    *,
    session: requests.Session | None = None,
    page_size: int | None = None,
    base: Base = CONTRATOS,
) -> list[dict[str, Any]]:
    """Filas completas que cumplen ``where_clause``, con páginas consistentes.

    Sin ``session`` pide las páginas en paralelo. Lanza
    :class:`SourceReloadedError` si el origen se recargó mientras tanto.
    """
    before = source_version(session, base)
    if session is None:
        pages = fetch_pages_parallel(where_clause, page_size=page_size, base=base)
        records = [r for page in pages for r in page]
    else:
        records = fetch_data(
            where_clause, session=session, page_size=page_size, base=base
        )
    _ensure_not_reloaded(before, source_version(session, base))
    logger.info("Descargadas %d filas de %s", len(records), base.name)
    return records


# --------------------------------------------------------------------------- #
# Descargas en paralelo                                                       #
# --------------------------------------------------------------------------- #
class _ThreadSessions:
    """Una ``requests.Session`` por hilo (no son seguras entre hilos)."""

    def __init__(self) -> None:
        self._local = threading.local()
        self._all: list[requests.Session] = []
        self._lock = threading.Lock()

    def get(self) -> requests.Session:
        session = getattr(self._local, "session", None)
        if session is None:
            session = requests.Session()
            self._local.session = session
            with self._lock:
                self._all.append(session)
        return session

    def close(self) -> None:
        for session in self._all:
            session.close()


def _count(where_clause: str, session: requests.Session, base: Base) -> int:
    params = {"$select": "count(*) AS n", "$where": where_clause}
    rows = _request_with_retry(base.resource_url, params, session).json()
    return int(rows[0]["n"]) if rows else 0


def fetch_pages_parallel(
    where_clause: str,
    *,
    select: str | None = None,
    page_size: int | None = None,
    base: Base = CONTRATOS,
    workers: int = FETCH_WORKERS,
) -> list[list[dict[str, Any]]]:
    """Todas las páginas de ``where_clause``, ``workers`` a la vez, en orden.

    Cuenta las filas y pide cada página por ``$offset`` con el mismo ``$order``
    estable que ``iter_pages``. Si el origen se recarga en medio, las páginas
    no son consistentes: quien llama debe verificar ``source_version``.
    """
    size = page_size or get_settings().socrata_page_size
    sessions = _ThreadSessions()

    def page(offset: int) -> list[dict[str, Any]]:
        params: dict[str, Any] = {
            "$where": where_clause,
            "$order": STABLE_ORDER,
            "$limit": size,
            "$offset": offset,
        }
        if select:
            params["$select"] = select
        return _request_with_retry(base.resource_url, params, sessions.get()).json()

    try:
        total = _count(where_clause, sessions.get(), base)
        with ThreadPoolExecutor(max_workers=workers) as pool:
            pages = list(pool.map(page, range(0, total, size)))
    finally:
        sessions.close()
    logger.info(
        "Descargadas %d filas de %s en %d páginas (%d en paralelo)",
        sum(len(p) for p in pages),
        base.name,
        len(pages),
        workers,
    )
    return pages


def _soql_in(column: str, values: Sequence[str]) -> str:
    quoted = ", ".join("'" + v.replace("'", "''") + "'" for v in values)
    return f"{column} in ({quoted})"


def fetch_by_ids(
    ids: Sequence[str],
    *,
    session: requests.Session | None = None,
    batch_size: int = ID_BATCH_SIZE,
    base: Base = CONTRATOS,
    workers: int = FETCH_WORKERS,
) -> list[dict[str, Any]]:
    """Descarga las filas completas de ``ids`` en lotes de ``batch_size``.

    Sin ``session`` hace ``workers`` peticiones a la vez (una sesión por hilo);
    con ``session`` (p.ej. en pruebas) va en secuencia. El orden se conserva.
    """
    chunks = [ids[i : i + batch_size] for i in range(0, len(ids), batch_size)]
    if session is not None or workers <= 1:
        records = _fetch_chunks_sequential(chunks, session, base)
    else:
        sessions = _ThreadSessions()

        def one(chunk: Sequence[str]) -> list[dict[str, Any]]:
            where = _soql_in(base.key, chunk)
            return fetch_data(where, session=sessions.get(), base=base)

        try:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                records = [r for part in pool.map(one, chunks) for r in part]
        finally:
            sessions.close()
    logger.info("Descargados %d registros de %d ids", len(records), len(ids))
    return records


def _fetch_chunks_sequential(
    chunks: list[Sequence[str]], session: requests.Session | None, base: Base
) -> list[dict[str, Any]]:
    owns_session = session is None
    session = session or requests.Session()
    records: list[dict[str, Any]] = []
    try:
        for chunk in chunks:
            where = _soql_in(base.key, chunk)
            records.extend(fetch_data(where, session=session, base=base))
    finally:
        if owns_session:
            session.close()
    return records
