#!/usr/bin/env bash
# =============================================================================
# S1-06: Initialize HDFS directory structure and upload smoke-test CSV
# Usage (from host):
#   docker exec odap-namenode bash /opt/hadoop-scripts/init-hdfs.sh
# =============================================================================
set -euo pipefail

HDFS_BASE_DIR="${HDFS_BASE_DIR:-/credit_card}"
SMOKE_CSV_SRC="/opt/hadoop-scripts/smoke_test_gold.csv"
SMOKE_CSV_DEST="${HDFS_BASE_DIR}/gold/smoke_test/smoke_test_gold.csv"

echo "[S1-06] Waiting for HDFS NameNode to leave safe mode..."
hdfs dfsadmin -safemode wait

echo "[S1-06] Creating standard HDFS directories under ${HDFS_BASE_DIR}..."
hdfs dfs -mkdir -p \
  "${HDFS_BASE_DIR}/silver" \
  "${HDFS_BASE_DIR}/quarantine" \
  "${HDFS_BASE_DIR}/fx_rates" \
  "${HDFS_BASE_DIR}/gold" \
  "${HDFS_BASE_DIR}/gold/smoke_test" \
  "${HDFS_BASE_DIR}/checkpoints"

echo "[S1-06] Setting write permissions (777) for local development containers..."
hdfs dfs -chmod -R 777 "${HDFS_BASE_DIR}"

if [ -f "${SMOKE_CSV_SRC}" ]; then
  echo "[S1-06] Uploading smoke-test CSV to ${SMOKE_CSV_DEST}..."
  hdfs dfs -put -f "${SMOKE_CSV_SRC}" "${SMOKE_CSV_DEST}"
  hdfs dfs -chmod 666 "${SMOKE_CSV_DEST}"
else
  echo "[S1-06] WARNING: ${SMOKE_CSV_SRC} not found; skipping smoke-test CSV upload."
fi

echo ""
echo "[S1-06] HDFS directory listing:"
hdfs dfs -ls -R "${HDFS_BASE_DIR}"

echo ""
echo "[S1-06] Done! Quick WebHDFS verification URL (from host):"
echo "  http://localhost:9870/webhdfs/v1${SMOKE_CSV_DEST}?op=OPEN"
