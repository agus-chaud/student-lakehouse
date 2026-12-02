#!/usr/bin/env bash
# Arranque y apagado prolijo de los servicios del pipeline.
#
#   scripts/lakehouse.sh up      levanta lo que falte y espera a que todo esté sano
#   scripts/lakehouse.sh down    detiene los contenedores sin borrar nada (datos y volúmenes quedan)
#   scripts/lakehouse.sh status  muestra el estado de cada servicio
#
# Por qué existe: el Codespace corre Docker dentro de un contenedor. Al apagarlo,
# ese Docker muere de golpe y, al volver a prender, a veces un contenedor no
# arranca (código 128) aunque tenga restart: always. "up" es idempotente: si todo
# ya está arriba no cambia nada; si algo quedó caído, lo levanta.
set -euo pipefail

cd "$(dirname "$0")/.."

SERVICES=(postgres postgres-2 redis minio airflow-init airflow-scheduler airflow-worker airflow-webserver airflow-triggerer)
LONG_RUNNING=(postgres postgres-2 redis minio airflow-scheduler airflow-worker airflow-webserver airflow-triggerer)
TIMEOUT_SECONDS=${TIMEOUT_SECONDS:-300}

# Estado de un servicio: "healthy", "running" (sin chequeo de salud), "starting" o "down".
service_state() {
  local id
  id=$(docker compose ps -q "$1" 2>/dev/null || true)
  if [ -z "$id" ]; then echo down; return; fi
  docker inspect -f '{{if not .State.Running}}down{{else if .State.Health}}{{if eq .State.Health.Status "healthy"}}healthy{{else}}starting{{end}}{{else}}running{{end}}' "$id"
}

status() {
  for s in "${LONG_RUNNING[@]}"; do
    printf '  %-18s %s\n' "$s" "$(service_state "$s")"
  done
}

up() {
  echo "Levantando servicios del pipeline..."
  docker compose up -d "${SERVICES[@]}"
  echo "Esperando a que estén sanos (hasta ${TIMEOUT_SECONDS} s)..."
  local waited=0 pending
  while :; do
    pending=()
    for s in "${LONG_RUNNING[@]}"; do
      case "$(service_state "$s")" in
        healthy|running) ;;
        *) pending+=("$s") ;;
      esac
    done
    if [ ${#pending[@]} -eq 0 ]; then
      status
      echo "Listo: todos los servicios están arriba."
      return 0
    fi
    if [ "$waited" -ge "$TIMEOUT_SECONDS" ]; then
      status
      echo "ERROR: no arrancaron a tiempo: ${pending[*]}" >&2
      echo "Revisa con: docker compose logs --tail 50 ${pending[*]}" >&2
      return 1
    fi
    sleep 5
    waited=$((waited + 5))
  done
}

down() {
  echo "Deteniendo servicios (los datos y volúmenes se conservan)..."
  docker compose stop
  echo "Listo: ya puedes apagar el Codespace."
}

case "${1:-}" in
  up) up ;;
  down) down ;;
  status) status ;;
  *) echo "Uso: $0 {up|down|status}" >&2; exit 2 ;;
esac
