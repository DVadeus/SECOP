"""Sesión DuckDB sobre el data lake Parquet (R2 o local)."""

from __future__ import annotations

import logging
from pathlib import Path
from types import TracebackType

import duckdb
import pandas as pd

from secop import history
from secop.bases import BASES, CONTRATOS, INTERADMINISTRATIVOS, Base
from secop.config import Settings, get_settings
from secop.query.combined import COMBINED_VIEW, CombinedView, combined_view_sql

logger = logging.getLogger(__name__)

VIEW_NAME = CONTRATOS.name
HISTORY_VIEW_NAME = CONTRATOS.history_view


def _q(value: str) -> str:
    """Escapa un literal SQL de una comilla simple."""
    return value.replace("'", "''")


class QueryEngine:
    """Abre una conexión DuckDB y expone una vista por base y su historial.

    Vistas: ``contratos`` e ``interadministrativos`` (cada una lee sólo su
    archivo de las carpetas ``year=*``), ``contratos_todos`` (ambas bases unidas,
    ver ``secop.query.combined``) y, si hay versiones reemplazadas,
    ``contratos_historial`` e ``interadministrativos_historial``, más
    ``*_historial_formato`` (versiones que sólo difieren por formato del origen,
    ver ``secop.noise``). Una vista sólo existe si hay archivos (ver
    ``has_view``).

    Úsese como context manager::

        with QueryEngine.from_source("r2") as qe:
            df = qe.run("SELECT count(*) FROM contratos")
    """

    def __init__(
        self,
        connection: duckdb.DuckDBPyConnection,
        globs: dict[str, str],
        history_globs: dict[str, str] | None = None,
    ) -> None:
        self._con = connection
        self.globs = dict(globs)
        #: Vista de historial -> glob (incluye ``*_historial_formato``).
        self.history_globs = dict(history_globs or {})
        self.views: set[str] = set()
        for base_name, glob in self.globs.items():
            self._create_view_if_files(BASES[base_name].name, glob)
        for view_name, glob in self.history_globs.items():
            self._create_view_if_files(view_name, glob, dedup=history.DEDUP_KEY)
        self._create_combined_view()

    def _columns(self, view: str) -> set[str]:
        return set(self.run(f"DESCRIBE {view}")["column_name"])

    def _create_combined_view(self) -> None:
        """``contratos_todos`` (ver ``secop.query.combined``) si existen ambas bases."""
        if not {CONTRATOS.name, INTERADMINISTRATIVOS.name} <= self.views:
            return
        sql = combined_view_sql(
            self._columns(CONTRATOS.name), self._columns(INTERADMINISTRATIVOS.name)
        )
        self._con.execute(sql)
        self.views.add(COMBINED_VIEW)

    @property
    def glob(self) -> str:
        """Glob de la base de contratos (compatibilidad)."""
        return self.globs[CONTRATOS.name]

    @property
    def has_history(self) -> bool:
        """Hay historial de contratos (compatibilidad; ver ``has_view``)."""
        return HISTORY_VIEW_NAME in self.views

    def has_view(self, name: str) -> bool:
        return name in self.views

    def require_view(self, name: str) -> None:
        """Error claro si una vista no existe (la base aún no tiene datos)."""
        if name not in self.views:
            raise LookupError(f"No hay datos para la vista {name!r} en este origen")

    def _create_view_if_files(
        self, name: str, glob: str, dedup: list[str] | None = None
    ) -> None:
        """Vista sobre ``glob`` si hay archivos.

        Con ``dedup`` muestra una sola fila por esas columnas (la de primera
        detección): el historial se escribe en archivos nuevos por anexo y un
        reintento puede repetir una versión. Nunca lee respaldos (``backup/``):
        con ``--path`` el glob es recursivo y los encontraría.
        """
        if not self._glob_has_files(glob):
            logger.debug("Sin archivos para la vista %s (%s)", name, glob)
            return
        sql = (
            f"CREATE OR REPLACE VIEW {name} AS "
            f"SELECT * EXCLUDE (filename) FROM read_parquet('{_q(glob)}', "
            f"hive_partitioning => true, union_by_name => true, filename => true) "
            f"WHERE NOT contains(replace(filename, '\\', '/'), '/backup/')"
        )
        if dedup:
            sql += (
                f" QUALIFY row_number() OVER (PARTITION BY {', '.join(dedup)} "
                f"ORDER BY {history.COL_DETECTADO}) = 1"
            )
        self._con.execute(sql)
        self.views.add(name)

    def _glob_has_files(self, glob: str) -> bool:
        row = self._con.execute("SELECT count(*) FROM glob(?)", [glob]).fetchone()
        return bool(row and row[0])

    # -- constructores ----------------------------------------------------- #
    @classmethod
    def from_source(
        cls,
        source: str,
        *,
        settings: Settings | None = None,
        path: str | Path | None = None,
    ) -> QueryEngine:
        settings = settings or get_settings()
        con = duckdb.connect(database=":memory:")
        if source == "r2":
            root = cls._configure_r2(con, settings)
            globs, history = cls._globs_r2(root)
        elif source == "local":
            globs, history = cls._globs_local(settings, path)
        else:
            raise ValueError(f"source desconocido: {source!r} (usa 'r2' o 'local')")
        return cls(con, globs, history)

    @staticmethod
    def _globs_r2(root: str) -> tuple[dict[str, str], dict[str, str]]:
        globs = {
            b.name: f"{root}/{b.lake_prefix}/year=*/{b.data_file}"
            for b in BASES.values()
        }
        hist: dict[str, str] = {}
        for b in BASES.values():
            suffix = history.history_glob_suffix(b)
            hist[b.history_view] = f"{root}/{b.history_prefix}/{suffix}"
            hist[b.format_history_view] = f"{root}/{b.format_history_prefix}/{suffix}"
        return globs, hist

    @staticmethod
    def _globs_local(
        settings: Settings, path: str | Path | None
    ) -> tuple[dict[str, str], dict[str, str]]:
        # Sólo el archivo compactado de cada base en cada "year=..."; así se
        # ignoran los part-*.parquet y carpetas sin partición Hive del ETL viejo
        # (p.ej. data/raw/nulls/). Con --path se busca recursivamente.
        def root(prefix: str) -> str:
            base_dir = Path(path) if path else settings.local_data_dir / prefix
            return base_dir.as_posix().rstrip("/")

        def history_glob(prefix: str, suffix: str) -> str:
            # Con --path se busca la carpeta del historial por nombre (así no se
            # mezcla con otros prefijos bajo la misma raíz).
            if path:
                return f"{root(prefix)}/**/{prefix.rsplit('/', 1)[-1]}/{suffix}"
            return f"{root(prefix)}/{suffix}"

        globs = {
            b.name: f"{root(b.lake_prefix)}/**/year=*/{b.data_file}"
            for b in BASES.values()
        }
        hist: dict[str, str] = {}
        for b in BASES.values():
            suffix = history.history_glob_suffix(b)
            hist[b.history_view] = history_glob(b.history_prefix, suffix)
            hist[b.format_history_view] = history_glob(b.format_history_prefix, suffix)
        return globs, hist

    @staticmethod
    def _configure_r2(con: duckdb.DuckDBPyConnection, settings: Settings) -> str:
        """Configura el acceso a R2 y devuelve la raíz del bucket (r2:// o s3://)."""
        settings.require_r2()
        con.execute("INSTALL httpfs; LOAD httpfs;")
        account = _q(settings.r2_account_id or "")
        key = _q(settings.r2_access_key_id or "")
        secret = _q(settings.r2_secret_access_key or "")
        try:
            con.execute(
                f"CREATE OR REPLACE SECRET secop_r2 (TYPE r2, "
                f"ACCOUNT_ID '{account}', KEY_ID '{key}', SECRET '{secret}')"
            )
            return f"r2://{settings.r2_bucket}"
        except duckdb.Error as exc:  # pragma: no cover - fallback poco común
            logger.warning("SECRET TYPE r2 falló (%s); se usa TYPE s3", exc)
            endpoint = _q((settings.r2_endpoint_url or "").removeprefix("https://"))
            con.execute(
                f"CREATE OR REPLACE SECRET secop_r2 (TYPE s3, "
                f"KEY_ID '{key}', SECRET '{secret}', "
                f"ENDPOINT '{endpoint}', URL_STYLE 'path', REGION 'auto')"
            )
            return f"s3://{settings.r2_bucket}"

    # -- API -------------------------------------------------------------- #
    def run(self, sql: str, params: list[object] | None = None) -> pd.DataFrame:
        """Ejecuta SQL y devuelve un DataFrame."""
        logger.debug("SQL: %s", sql)
        return self._con.execute(sql, params or []).df()

    def count(self, base: Base | CombinedView = CONTRATOS) -> int:
        self.require_view(base.name)
        value = self.run(f"SELECT count(*) AS n FROM {base.name}").iat[0, 0]
        return int(value)  # pyright: ignore[reportArgumentType]

    def partition_summary(self, base: Base | CombinedView = CONTRATOS) -> pd.DataFrame:
        self.require_view(base.name)
        return self.run(
            f"SELECT year, count(*) AS filas FROM {base.name} "
            f"GROUP BY year ORDER BY year"
        )

    def date_range(
        self, base: Base | CombinedView = CONTRATOS
    ) -> tuple[pd.Timestamp | None, pd.Timestamp | None]:
        self.require_view(base.name)
        col = base.partition_date_column
        row = self.run(
            f"SELECT min({col}) AS lo, max({col}) AS hi FROM {base.name}"
        ).iloc[0]
        return row["lo"], row["hi"]

    def close(self) -> None:
        self._con.close()

    def __enter__(self) -> QueryEngine:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        del exc_type, exc, tb
        self.close()
