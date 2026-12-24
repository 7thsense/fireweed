#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
OUT="${ROOT}/target/site-pages"
REMOTE="${REMOTE:-origin}"
BRANCH="${BRANCH:-gh-pages}"

MICROSITE_STAGE_DIR="${OUT}" bash "${ROOT}/scripts/ci/microsite-gate.sh"

WORKDIR="$(mktemp -d)"
cleanup() { rm -rf "${WORKDIR}"; }
trap cleanup EXIT

cp -a "${OUT}/." "${WORKDIR}/"
cd "${WORKDIR}"
git init -b "${BRANCH}" >/dev/null
git config user.email "${GIT_AUTHOR_EMAIL:-41898282+github-actions[bot]@users.noreply.github.com}"
git config user.name "${GIT_AUTHOR_NAME:-github-actions[bot]}"
git add -A
git commit -m "Deploy Fireweed microsite to GitHub Pages" >/dev/null
git remote add origin "$(git -C "${ROOT}" remote get-url "${REMOTE}")"
git push -u origin "HEAD:${BRANCH}" --force
echo "Published ${BRANCH} → GitHub Pages (https://7thsense.github.io/fireweed/)"
