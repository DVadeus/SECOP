# CLAUDE.md

Guía para trabajar en este repositorio y registro del análisis del código.
Última revisión: 2026-12-10 (rama `fix/clasificar-rapido`).

## Qué es

ETL de dos **bases** de datos.gov.co (API Socrata) hacia un data lake Parquet en
**Cloudflare R2**, más una CLI (`secop`) que consulta el lake con **DuckDB** y exporta a
Excel/CSV/Parquet. Usuario final: la UAN del Concejo de Bogotá (reemplaza búsquedas
manuales en SECOP / PACO).

| Base (`--base`) | Dataset | Contenido |
|---|---|---|
| `contratos` (por defecto) | `jbjy-vk9h` | Contratos SECOP II, ~6,1 M filas, 95 columnas |
| `interadministrativos` | `s484-c9k3` | Convenios interadministrativos SECOP I y II, ~87 mil filas, 27 columnas |

Fuera de alcance (ver `memory-bank/productContext.md`): dashboards, ML, estadística,
KPIs. La capa de consulta sólo filtra, agrega y exporta.

Prioridades: corrección > rendimiento, fiabilidad > velocidad, reproducibilidad >
comodidad. **Nunca se borra un contrato del lake**, aunque el origen lo elimine
(decisión del usuario: SECOP es un registro público y las desapariciones son evidencia).
Única excepción, también del usuario (2026-12-10): las versiones reemplazadas que
sólo difieren por **formato del origen** (`noise.format_only`) se descartan, porque no
aportan información y R2 debe quedar en el plan gratuito (10 GB; ver "Costo de R2").

## Comandos

```bash
uv sync                                   # instala (Python 3.13, ver .python-version)
uv run pytest                             # excluye tests marcados 'integration'
uv run ruff check . && uv run ruff format --check .
uv run basedpyright secop                 # modo "standard"

# Todos aceptan --base contratos|interadministrativos (por defecto contratos);
# query e info también --base todas (vista combinada contratos_todos)
uv run secop etl backfill --start 2018 --end 2026 --target r2 [--year Y --force]
uv run secop etl incremental [--target local] [--base interadministrativos] [--max-minutos 90]
uv run secop etl revisar [--max-minutos 90]   # revisión completa mensual (contratos)
uv run secop etl reparar [--aplicar]      # sin --aplicar sólo informa
uv run secop query --nit-entidad 900475780 --year-from 2024 -o out.xlsx [--source local --path DIR]
uv run secop query --base interadministrativos --plataforma SECOP_I -o conv.xlsx
uv run secop query --base todas --nit-entidad 900475780 --solo-interadministrativos -o unp.xlsx
uv run secop historial --nit-proveedor 830125075 -o versiones.xlsx
uv run secop sql "SELECT year, count(*) FROM contratos GROUP BY 1" [-o out.csv]
uv run secop info [--source local]
```

Estado: 162 tests pasan, ruff y basedpyright sin errores.

## Arquitectura

```
Socrata ─► foto ligera (id, ua, fecha_inicio) ─► diff vs índice ─► fetch_by_ids (paralelo)
                                                                        │
                    transform ─► stage_batch (Spool en disco) ─► apply_spool (1 vez/partición)
                                                                        │
         raw/contratos/year=*/data.parquet  ◄── merge_versions ──► raw/contratos_historial/
                                                    └─ noise.format_only ──► descartadas
         state/id_index.parquet · state/contratos.json · _manifest.json
                                                                        │
                    query.engine (DuckDB: vistas contratos y contratos_historial) ─► export
```

| Módulo | Responsabilidad |
|---|---|
| `secop/bases.py` | `Base` (dataclass congelada): dataset, `data_file` por partición, claves de estado/índice/manifest/marca, clave, versión, fecha de partición, `SchemaSpec`, `strategy` (`snapshot_diff`/`full_refresh`), `grouped`, `column_pairs` (mapeo a contratos), `recency_column`, `platform_column`. `CONTRATOS` (rutas originales) e `INTERADMINISTRATIVOS`. Todas las funciones reciben `base` (por defecto `CONTRATOS`). |
| `secop/config.py` | Constantes de contratos (alias de `CONTRATOS`) y `Settings` (pydantic-settings, `.env` en la raíz; `get_settings()` cacheado). |
| `secop/extract.py` | `iter_pages`/`fetch_data` (`$order=:id`, 4 reintentos, `$select` opcional). `fetch_pages_parallel` (`count(*)` y páginas por `$offset`, `FETCH_WORKERS=4`, una sesión por hilo). `fetch_snapshot` (foto ligera, verifica `rowsUpdatedAt` antes y después → `SourceReloadedError`). `fetch_by_ids` (`id_contrato in (...)`, 200 por petición, en paralelo sin `session`). `fetch_where_checked` (cualquier `$where`, paralelo y verificado; `fetch_all_checked` la usa para `full_refresh`). |
| `secop/schema.py` / `transform.py` | Clasificación de columnas y tipado de registros crudos. Nunca rellena NULLs. |
| `secop/lake.py` | Partición `year=YYYY` por `fecha_de_inicio_del_contrato` (nulo o fuera de `[2000, año+2]` → `year=unknown`). `merge_versions`: una versión por id (gana `ultima_actualizacion` mayor; empate → la recién llegada) y devuelve las perdedoras con contenido distinto. `upsert_partition` escribe historial **antes** que la partición y nunca elimina ids. `move_out_ids` saca ids de una partición pasándolos al historial. En bases `grouped` (`_merge_groups`) la versión es el contrato completo (multiconjunto de hashes de fila) y todas sus filas van a la partición del año válido más temprano. `upsert` devuelve `MergeResult` (`changed`, `applied`, `format_discarded`); si nada cambió (ni contratos nuevos ni versiones existentes reemplazadas) no reescribe. `_record_superseded`: las versiones de sólo formato (`noise.format_only`) se descartan (devuelve cuántas) y, con `hidden_motivo` (revisión), los cambios con la misma columna de versión van con ese motivo. |
| `secop/history.py` | Historial anexable en `raw/contratos_historial/detectado=YYYY-MM-DD/`: cada anexo es un archivo nuevo (`part_key`: `<stem>-<HHMMSSffffff>-<año>-<motivo>.parquet`), nunca se lee ni reescribe. Columnas `year`, `historial_motivo` (`version_reemplazada`, `fecha_completada`, `fecha_eliminada_en_origen`, `cambio_sin_fecha`), `historial_detectado_utc`, `historial_hash` (`None`≡`NaN`). Las vistas deduplican por `DEDUP_KEY` (hash, year, motivo). |
| `secop/noise.py` | `format_only(old, new, base)`: diferencias sólo de formato del origen (fecha del mismo día, número < 1, `Base.bulk_filled_columns` que estaba vacía, `Base.relabeled_null_columns` a nulo). `equal` nula-segura. |
| `secop/spool.py` | `Spool`: lotes descargados en Parquet temporales por partición destino (más los de fecha eliminada y `dated_ids`); se aplica una vez al final. |
| `secop/budget.py` | `Budget(max_minutes)`: `can_fetch_more()` deja `APPLY_RESERVE_MINUTES=25` para aplicar. |
| `secop/review.py` | Revisión completa mensual: unidades `AAAA-MM` (2018 → año del ciclo) + `cola`, aplicadas por trimestre con `hidden_motivo=cambio_sin_fecha`; avance en `PipelineState.revision` (`ciclo`, `hechos`, `completa`); recarga del origen → reintento y si no, unidad pendiente. Sólo `snapshot_diff`. |
| `secop/index.py` | Índice `state/id_index.parquet`: una fila por (id, partición) con su `ultima_actualizacion`. Reconstruible desde el lake (`build_from_lake`, ~30 s en R2). Da `row_counts` y el watermark informativo. |
| `secop/diff.py` | DuckDB: qué ids bajar comparando la foto con el índice (no está en su partición destino; versión más nueva; origen borró la fecha y trae versión nueva). `same_day_updates`: cuántos sólo cambian la hora del mismo día (aviso > 100.000). |
| `secop/pipeline.py` | `stage_batch` clasifica un lote (con las filas del índice de sus ids, `_index_rows_of`) y lo acopia; `apply_spool` aplica las reglas entre particiones con una escritura por partición (`_apply_batch` = ambos). `backfill()` (por año, reanudable, siempre fusiona), `incremental(max_minutes=)` (foto → diff → fetch por lotes de 50.000 ids hasta agotar el presupuesto → aplicar; `pending`), `repair()` (saca de `unknown` los ids que ya están con fecha, con respaldo). Bases `full_refresh`: `_full_refresh` (baja todo y fusiona por contenido; `backfill` ignora años). `begin_run`/`finish_run` gestionan la marca, índice, estado y manifest de cada base (`pendientes` sólo los escribe el incremental). `apply_spool` devuelve `Applied` (contratos y versiones de formato descartadas) y `record_result` lo suma al `RunResult`. `month_where`/`tail_where`. |
| `secop/state.py` | `PipelineState` en `state/contratos.json`. `ultima_actualizacion` es **informativo** (máximo del índice); la extracción no depende de él. También `pendientes`, `actualizaciones_mismo_dia` y `revision`. |
| `secop/storage/` | Protocolo `ObjectStore` y `R2Store` (boto3) / `LocalStore` (escritura atómica). |
| `secop/query/` | `QueryEngine`: una vista por base (`contratos`, `interadministrativos`, glob `year=*/<data_file>`), su `*_historial` (deduplicada), sólo si hay archivos (`has_view`/`require_view`); todas excluyen rutas con `/backup/`. `filters.build_query(spec, base)` / `build_history_query`: filtros con nombres de contratos traducidos con `column_map` (`UnsupportedFilterError` si no hay columna); `--nit-entidad` en interadministrativos vía `codigo_entidad` de contratos (sólo SECOP II); `plataforma`. `combined.py`: vista `contratos_todos` (ambas bases, sólo con `--base todas`/`sql`; `TODAS` como destino de filtros, `solo_interadministrativos`). Exportador por extensión. |
| `secop/cli.py` | Typer: `etl backfill|incremental|revisar|reparar`, `query`, `historial`, `sql`, `info`; `--base`, `--plataforma`, `--max-minutos`. `SourceReloadedError` → código de salida 75 (`_retryable`). |

Reglas entre particiones (`pipeline._apply_batch`):

- `year=unknown` → año real: la versión con fecha va a su año; la copia sin fecha sale
  de `unknown` al historial (`fecha_completada`).
- Año A → año B: se conservan ambas copias en el lake (evidencia); se avisa en el log.
- Año real → sin fecha en el origen: se conserva la versión con fecha; la nueva va al
  historial (`fecha_eliminada_en_origen`).

CI: `.github/workflows/etl-weekly.yml`, lunes 06:00 UTC: `etl incremental
--max-minutos 90` (contratos, límite del paso 125 min), luego `etl incremental --base
interadministrativos` (`if: always()`, 25 min) y `etl revisar --max-minutos 90` (sólo
si lo anterior terminó bien; 105 min; no hace nada si el mes está completo). Los dos
incrementales pasan por `.github/scripts/con-reintento.sh`: un reintento a los 15 min
**sólo** con código 75 (recarga del origen). Job de 270 min; `checkout@v7` y
`setup-uv@v10.4.2` (Node 24). Con `workflow_dispatch` + `year` hace
`backfill --year Y --force` de contratos (fusiona, no borra).

## Convenciones

De `memory-bank/codingStandards.md` y del propio código:

- Python ≥ 3.13, `from __future__ import annotations`, type hints en todo.
- `pathlib`, `logging` (nunca `print` fuera de la salida Rich de la CLI).
- Funciones de < 50 líneas; dataclasses (`slots=True`) para estructuras de datos.
- No capturar `Exception` genérica salvo para relanzar (única excepción: `_print_state`
  en la CLI, marcada `noqa: BLE001`).
- Docstrings y mensajes en español. Ruff (`E,F,I,UP,B`, línea 88, comillas dobles).
- Tests con `LocalStore` en `tmp_path`, origen simulado con `monkeypatch` sobre
  `pipeline.fetch_snapshot`/`fetch_by_ids` (contratos) o `pipeline.fetch_all_checked`
  (interadministrativos); nada de red. Tests contra Socrata/R2 reales llevan
  `@pytest.mark.integration`.
- Lo que distingue a un dataset va en su `Base` (`secop/bases.py`); no hardcodear
  nombres de columna ni rutas. Para agregar un dataset: definir la `Base`, registrarla
  en `BASES` y (si es otra estrategia) despacharla en `pipeline`.
- En Git Bash de Windows, los heredocs con `\\n` se convierten en saltos reales: para
  editar código con secuencias de escape usar la herramienta Edit, no scripts.

## Contrato de datos (no romper)

Detalle en `memory-bank/datasetContract.md` e `incrementalStrategy.md`.

- Nunca borrar contratos del lake. Toda versión reemplazada con información va al
  historial; las de sólo formato del origen se descartan (decisión del 2026-12-10).
- Exactamente un archivo compactado **por base** en cada partición (`data.parquet`,
  `interadministrativos.parquet`); nunca `part-*`. Cada vista lee sólo su archivo.
- En interadministrativos la unidad es el contrato completo (varias filas en SECOP I):
  nunca partirlo entre años ni versionarlo por fila.
- Un id nunca debe estar a la vez en `year=unknown` y en un año real.
- Historial antes que partición; índice, estado y manifest al final; marca de corrida.
- El historial sólo se anexa (un archivo nuevo por anexo); la única reescritura fue la
  migración `separar-formato` del 2026-12-10 (ya retirada), con respaldo y conteos
  verificados.
- Nunca rellenar NULLs. Tiempos tratados como UTC (naive en Parquet).
- `year` es string (partición Hive); usar `TRY_CAST(year AS INTEGER)`.
- Si se cambian tipos o columnas en `schema.py`, subir `SCHEMA_VERSION`.

## Hallazgos del análisis y estado

Auditoría de R2 vs origen (2026-10-09, sólo lectura) y estado tras la limpieza del
2026-10-10:

| Hallazgo | Medida | Estado |
|---|---|---|
| Origen se recarga a diario; `:updated_at`/`:id` inútiles | todas las filas con el mismo `:updated_at` | Diseño: foto + índice |
| `ultima_actualizacion` nula en el origen | 2.139.277 de 5.621.358 (38 %) | Etapa 5–6 |
| Contratos del origen ausentes en R2 (nuevos sin `ua`) | 95.467 | Cargados (incremental 2026-10-10) |
| `unknown` en R2 que ya tienen fecha en el origen | 30.869 | Movidos a su año (incremental 2026-10-10) |
| Ids en `unknown` y además en un año real | 1.916 | Movidos al historial (`etl reparar --aplicar`) |
| Ids en dos años reales | 10 | Se conservan (evidencia) |
| Ids en R2 que ya no están en el origen | 491.931 (sobre todo Borrador/Cancelado) | Se conservan (decisión) |
| Ids duplicados dentro del propio origen | 298 | `merge_versions` |

Limpieza de R2 (2026-10-10, tras integrar el PR #1):

1. Respaldo completo (copia en el servidor, verificada por tamaño y ETag) en
   `backup/20261010T062725Z/`: estado del 2026-10-05, 23 objetos, 2,12 GB. `etl
   reparar` dejó además `backup/20261010T063107Z/` (unknown, estado, manifest). El
   usuario los mandó borrar el 2026-12-10 (costo de R2).
2. `secop etl reparar --aplicar`: 1.916 copias de `unknown` al historial.
3. `secop etl incremental`: 139.938 ids descargados; 13.602 versiones reemplazadas al
   historial.
4. Auditoría final contra una foto nueva del origen: 0 contratos faltantes, 0 ids en
   `unknown` y en un año real, 0 pendientes; índice, manifest y `row_counts`
   coinciden con el lake (6.113.001 filas). Historial: 32.785 `fecha_completada` y
   13.602 `version_reemplazada`.

GitHub Actions: el workflow corrió con éxito todos los lunes desde 2026-09-07 (5
corridas), pero con el código viejo; los datos faltantes eran un límite del diseño, no
un fallo de ejecución. El cron (06:00 UTC) arranca con 5–7 h de retraso por la carga
de GitHub. La corrida #6 (2026-10-12, 23 min) fue la primera con el código nuevo:
6.120.107 filas, 11 contratos en dos años.

Perfil de `s484-c9k3` (2026-10-12, sólo lectura) que definió la base
interadministrativos (PR `feat/base-interadministrativos`):

- Esquema distinto al de contratos: 27 columnas, sólo 7 con el mismo nombre. Sin
  `ultima_actualizacion` ni `nit_entidad`. Mapeo medido en
  `memory-bank/columnMapping.md` (22 equivalencias; `unspsc_id_clase` no se mapea).
- 87.254 filas: 33.735 de SECOP I y 53.519 de SECOP II. En SECOP I un contrato tiene
  una fila por parte o por `origen_de_los_recursos` (+23 filas idénticas): no hay clave
  por fila, la unidad es el contrato (85.852 contratos, 87.231 filas al cargar).
- El 95,5 % de su SECOP II ya está en contratos; contratos tiene 127.146 contratos
  justificados como convenio interadministrativo, sólo el 42 % está en `s484-c9k3`.
- Vista combinada `contratos_todos` (`secop/query/combined.py`, rama
  `feat/vista-combinada`): parte A = todas las filas de contratos + columnas nuevas
  de los convenios solapados (1:1 por `id_contrato`); parte B = filas de
  interadministrativos que no están en contratos, renombradas con `column_map`. No
  completa datos (p.ej. `nit_entidad` NULL en parte B). En R2: 6.120.107 + 33.712
  SECOP I + 76 SECOP II = 6.153.895 filas. Diseño y mapeo en `columnMapping.md`.
- Primera carga en R2 (2026-10-12, desde la rama, antes de integrar el PR: el código
  de `main` sólo lee `*/data.parquet`): 85.852 contratos en 87.231 filas (33.712
  SECOP I, 53.519 SECOP II), 28 particiones, ~19 MB. Antes/después se compararon los
  ETag de los 52 objetos previos: ninguno cambió (31 objetos nuevos). Una segunda
  corrida escribió 0 contratos y sólo reescribió estado y manifest.

Defectos del código y etapa que los corrigió (commits del PR #1, `fix/integridad-lake`):

1. Lake local / glob leía `part-*` del ETL viejo; README y notebook usaban `data/raw` →
   **Etapa 1**.
2. Historial de versiones (requisito nuevo) → **Etapa 2**.
3. Duplicados entre particiones; backfill `--force` sobrescribía (borraba contratos);
   `compact` global descartaba copias en años distintos → **Etapa 3**.
4. `row_counts` incompleto en backfill reanudado → **Etapa 4**.
5. Contratos sin `ultima_actualizacion` invisibles al incremental → **Etapa 5**.
6. Watermark inseguro (un backfill reanudado podía adelantarlo y perder cambios de
   años omitidos; no "seguro", como decía la primera versión de este análisis) →
   **Etapa 6**: la extracción ya no depende del watermark.
7. Costo: `unknown` (136 MB) se leía en cada lote → **Etapa 7** (índice fiable con
   marca de corrida).
8. Datos ya escritos en R2 → **Etapa 8** (`etl reparar`).
9. El resumen de la corrida sumaba el tamaño total de cada partición en cada lote
   (reportó 8.812.912 "filas escritas" sobre un lake de 6,1 M) → `contracts_written`
   cuenta los contratos aplicados (rama `fix/reporte-incremental`).
10. El aviso de cambio de año saltaba también con contratos ya conocidos en dos años →
    sólo avisa de cambios nuevos (rama `fix/reporte-incremental`).

Corridas #8–#14 canceladas por tiempo (análisis del 2026-12-09, rama
`fix/incremental-volumen`; detalle en `memory-bank/incrementalStrategy.md`):

| Evidencia | Medida |
|---|---|
| Paso que falla | "Incremental contratos", 120 min y cancelado en #8 (10-26) … #14 (12-07); #6 y #7 en 23 y 31 min |
| Causa | El origen pasó `ultima_actualizacion` de sólo fecha a fecha y hora: 3.717.246 filas con hora, 0 a medianoche; `10:57` del mismo día es "más nuevo" que `00:00` → ~3,7 M contratos "actualizados" de una vez |
| Volumen | 330–674 mil versiones reemplazadas por corrida (antes 4–17 mil); 3.775.081 en 7 semanas |
| Amplificadores | descarga por id secuencial (~57 min por 590 mil ids); cada partición grande reescrita por lote; historial del día releído y reescrito en cada anexo (hasta 221 MB) |
| Consecuencias | proceso huérfano escribiendo tras el límite; estado y manifest del 2026-10-19; marca pendiente; índice reconstruido cada lunes |
| Pendientes al 2026-12-09 | **0** (el rezago terminó por sí solo; sólo faltaba cerrar estado, manifest y marca) |
| Ruido | 2.695.487 de 3.775.081 versiones (71,4 %) son sólo formato (`separar-formato`, aplicada en R2); en la muestra, el 18,6 % trae cambios de fondo sin nueva fecha |

Corrección por etapas (PR #5, un commit cada una): presupuesto y cierre limpio;
reintento sólo con código 75; acopio y una escritura por partición; historial
multiarchivo; descargas en paralelo (foto 1.596 → 347 s; por id ~6×); separación del
ruido de formato; migración `separar-formato`; revisión mensual; workflow; pruebas;
documentos.

Aplicado en R2 el 2026-12-10, desde `main` tras integrar el PR #5:

1. `secop etl separar-formato --aplicar`: los 7 archivos de historial del 26-oct al
   7-dic pasaron de 3.861.760 a 1.166.273 filas; 2.695.487 a
   `raw/contratos_historial_formato/` (conteos verificados contra el respaldo).
2. `secop etl incremental` (14 min, foto en 6 min): 24.592 contratos, 23.369
   versiones al historial, 0 pendientes; marca borrada, estado y manifest al día.
3. Tras integrar el PR #6, primera `secop etl revisar --max-minutos 90`: se detuvo
   limpia a los 69 min con 37 de 109 unidades (2018-01 → 2021-01), sin recargas.
   699.723 filas; 310.191 contratos actualizados = 159.558 cambios sin fecha al
   historial (13 archivos, 55 MB) + 150.633 versiones de sólo formato descartadas.
   Los cambios sin fecha son de fondo: `entidad_centralizada` reclasificada (55 % de
   las versiones), código UNSPSC (16 %), `nombre_entidad` (13 %), dirección de
   ejecución (12 %), representante legal (~7 %).

Lentitud hallada en esa revisión (rama `fix/clasificar-rapido`): 43 de los 69 min se
fueron en `pipeline._classify`, que buscaba los 6,2 M ids del índice con `isin`; con
texto de Arrow, pandas recorre en Python los valores buscados (70-90 s por unidad de
la revisión y por lote del incremental, aun con 4 mil filas). `_index_rows_of` filtra
el índice por las ids del lote: 0,4 s con el índice real y la misma clasificación.

## Costo de R2

El usuario no puede pagar R2: el bucket debe quedar bajo los **10 GB** del plan
gratuito (se cobra el promedio de GB por mes). El 2026-12-10 llegó a 9,82 GB y, por
decisión del usuario, se borraron 7,04 GB (272 objetos): el archivo de formato (1,10
GB), el respaldo de la migración (1,38 GB), los respaldos de octubre (2,25 GB) y el
respaldo completo del mismo día (2,31 GB). Quedó en **2,79 GB** (lake 2,24, historial
0,47, estado 0,07) y sin respaldos. Desde entonces las versiones de sólo formato se
descartan (rama `fix/descartar-formato`): sin eso, la primera revisión mensual habría
archivado ~2,0 M más (~0,8 GB), porque 2.220.488 contratos sin `ultima_actualizacion`
conservan en el lake las columnas ambientales vacías que el origen ya rellenó. Tras la
primera revisión parcial el bucket pesa 2,84 GB (historial 0,53); si el resto del
ciclo cambia al mismo ritmo, sumará ~0,4 GB más.

Antes de crear respaldos o archivos nuevos en R2, medir el bucket y preguntar.

Pendientes / limitaciones conocidas:

- Terminar el primer ciclo de revisión (faltan 72 unidades, desde 2021-02) en las
  corridas de Actions y comprobar que terminan en verde.
- Los cambios sin nueva `ultima_actualizacion` (o con ella nula) se detectan sólo en
  la revisión mensual, no en el incremental semanal.
- `documentos_tipo` "No definido" (918.914 filas) queda NULL: la columna se tipa como
  booleana Si/No. Documentado, sin cambio de esquema.
- Cada partición tocada se reescribe completa (contrato de un archivo por partición);
  `year=2025` pesa ~380 MB. La revisión mensual la reescribe una vez por trimestre.
- Interpolación en `$where` de Socrata con f-strings: sólo valores internos (fechas,
  ids escapados), nunca entrada de usuario. `secop sql` ejecuta SQL arbitrario por
  diseño (herramienta local).
- `Settings` acepta el token heredado `ID_TOKEN` como alias de `SOCRATA_APP_TOKEN`.
- El estado de interadministrativos en R2 aún guarda el watermark por defecto
  (2018-01-01) hasta su próxima corrida, que lo cambia a `null`; la CLI ya muestra
  "no aplica" (rama `feat/vista-combinada`).

## Otros archivos

- `memory-bank/`: contexto de producto, contrato de los datos, estrategia incremental,
  mapeo de columnas entre bases y estándares de código. Mantenerlos coherentes con el
  código al cambiar el diseño.
- `notebooks/exploracion.ipynb`: exploración con `QueryEngine` y `QuerySpec`
  (grupo de dependencias `analysis`).
- `data/` y `.env` están en `.gitignore`; no commitear datos ni secretos. `data/raw/`
  es la caché del ETL viejo; el lake local es `data/lake/`.
