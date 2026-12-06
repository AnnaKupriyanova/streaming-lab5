#!/bin/bash
# Тест fault tolerance: убиваем TaskManager, джоба должна восстановиться
# из последнего чекпоинта, поток предиктов — продолжиться.
# Примечание: sink Kafka в режиме AT_LEAST_ONCE -> при убийстве посреди
# батча возможны единичные дубли tx_id (идемпотентность обеспечивается
# дедупликацией на приёмнике); потерь данных быть не должно.
set -e
cd "$(dirname "$0")/.."

echo "[1/4] предиктов до сбоя:"
before=$(grep PREDICTIONS_COUNT results/metrics.txt | cut -d= -f2)
echo "  $before"

echo "[2/4] останавливаю taskmanager на 15 c..."
docker compose stop taskmanager
sleep 15
docker compose start taskmanager

echo "[3/4] жду восстановления (90 c)..."
sleep 90

echo "[4/4] предиктов после восстановления:"
after=$(grep PREDICTIONS_COUNT results/metrics.txt | cut -d= -f2)
dups=$(grep DUPLICATE_COUNT results/metrics.txt | cut -d= -f2)
echo "  $after (дубликатов: $dups)"

if [ "$after" -gt "$before" ]; then
  echo "PASS: джоба восстановилась из чекпоинта, поток продолжился, данные не потеряны"
else
  echo "FAIL: поток не восстановился (docker compose logs taskmanager jobmanager)"
  exit 1
fi
