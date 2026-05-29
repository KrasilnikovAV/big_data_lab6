#!/usr/bin/env bash
set -euo pipefail

PROJECT_NAME="big_data_lab6_mysql_kmeans"
DIST_DIR="dist"
STAGE_DIR="${DIST_DIR}/${PROJECT_NAME}"
ZIP_PATH="${DIST_DIR}/${PROJECT_NAME}.zip"

rm -rf "${STAGE_DIR}" "${ZIP_PATH}"
mkdir -p "${STAGE_DIR}"

cp README.md "${STAGE_DIR}/"
cp report.md "${STAGE_DIR}/"
cp requirements.txt "${STAGE_DIR}/"
cp Dockerfile "${STAGE_DIR}/"
cp .dockerignore "${STAGE_DIR}/"
cp docker-compose.yml "${STAGE_DIR}/"
cp build_distribution.sh "${STAGE_DIR}/"
mkdir -p "${STAGE_DIR}/src"
cp src/wordcount.py "${STAGE_DIR}/src/"
cp src/kmeans_mysql.py "${STAGE_DIR}/src/"
cp src/load_openfoodfacts_to_mysql.py "${STAGE_DIR}/src/"
cp -R src/spark_jobs "${STAGE_DIR}/src/"
cp -R src/sql "${STAGE_DIR}/src/"

mkdir -p "${STAGE_DIR}/data"
cp data/data_for_wordcount.txt "${STAGE_DIR}/data/"
cp data/sample_openfoodfacts.csv "${STAGE_DIR}/data/"
cp -R data/mysql_init "${STAGE_DIR}/data/"

if [ -d outputs/mysql_kmeans ]; then
  mkdir -p "${STAGE_DIR}/outputs"
  cp -R outputs/mysql_kmeans "${STAGE_DIR}/outputs/"
fi

find "${STAGE_DIR}" -name ".DS_Store" -delete
find "${STAGE_DIR}" -name ".*.crc" -delete

(
  cd "${DIST_DIR}"
  zip -qr "${PROJECT_NAME}.zip" "${PROJECT_NAME}"
)

echo "Created ${ZIP_PATH}"
