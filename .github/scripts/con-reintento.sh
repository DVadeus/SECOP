#!/usr/bin/env bash
# Ejecuta el comando recibido y lo reintenta UNA vez, tras 15 min, sólo si salió
# con el código 75 (el origen se recargó durante la descarga; la CLI aborta antes
# de escribir). Cualquier otro código se devuelve tal cual, sin reintentar.
set -uo pipefail

EXIT_SOURCE_RELOADED=75
ESPERA_SEGUNDOS="${ESPERA_SEGUNDOS:-900}"

"$@"
rc=$?
if [ "$rc" -ne "$EXIT_SOURCE_RELOADED" ]; then
  exit "$rc"
fi

echo "El origen se recargó durante la descarga; reintento en $((ESPERA_SEGUNDOS / 60)) min."
sleep "$ESPERA_SEGUNDOS"
"$@"
