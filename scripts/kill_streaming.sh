#!/bin/bash
# Simulasi "job streaming mati mendadak": bunuh driver Spark LALU hentikan aplikasi YARN-nya
# (kalau aplikasi YARN dibiarkan hidup, ia menahan memori cluster dan job baru tidak kebagian).
pkill -9 -f stream_ingest.py || true
sleep 2
for app in $(yarn application -list -appStates RUNNING,ACCEPTED 2>/dev/null | awk '/application_/ {print $1}'); do
  yarn application -kill "$app"
done
sleep 3
echo "--- aplikasi YARN yang masih berjalan (harus 0):"
yarn application -list -appStates RUNNING,ACCEPTED 2>/dev/null | grep -c application_ || true
