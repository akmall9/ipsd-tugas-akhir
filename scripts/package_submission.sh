#!/usr/bin/env bash
set -euo pipefail

GROUP_NUM="${1:-X}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DIST_DIR="${ROOT_DIR}/dist"
STAGE_DIR="${DIST_DIR}/FinalProject_IPSD_Group${GROUP_NUM}"
ZIP_PATH="${DIST_DIR}/FinalProject_IPSD_Group${GROUP_NUM}.zip"

rm -rf "${STAGE_DIR}" "${ZIP_PATH}"
mkdir -p "${STAGE_DIR}"

cp "${ROOT_DIR}/notebooks/FinalProject_IPSD_ETL.ipynb" "${STAGE_DIR}/FinalProject_IPSD_ETL.ipynb"
cp "${ROOT_DIR}/sql/schema.sql" "${STAGE_DIR}/schema.sql"
cp "${ROOT_DIR}/README.md" "${STAGE_DIR}/README.md"
if [[ -f "${ROOT_DIR}/links.txt" ]]; then
  cp "${ROOT_DIR}/links.txt" "${STAGE_DIR}/links.txt"
fi
if [[ -f "${ROOT_DIR}/report/Report_FinalProject_IPSD_Group${GROUP_NUM}.pdf" ]]; then
  cp "${ROOT_DIR}/report/Report_FinalProject_IPSD_Group${GROUP_NUM}.pdf" "${STAGE_DIR}/Report_FinalProject_IPSD_Group${GROUP_NUM}.pdf"
else
  echo "WARNING: report/Report_FinalProject_IPSD_Group${GROUP_NUM}.pdf not found yet."
fi

(cd "${DIST_DIR}" && python3 -m zipfile -c "${ZIP_PATH}" "FinalProject_IPSD_Group${GROUP_NUM}")
echo "Packaged submission archive: ${ZIP_PATH}"
ls -lh "${ZIP_PATH}"
