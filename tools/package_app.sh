#!/usr/bin/env bash
# Build an installable Splunk app package: dist/large_export-<version>.tgz
set -euo pipefail
cd "$(dirname "$0")/.."
version=$(sed -n 's/^version *= *//p' large_export/default/app.conf | head -1)
mkdir -p dist
out="dist/large_export-${version}.tgz"
# Splunk Cloud vetting rejects hidden files, local/ config and odd file modes.
find large_export -type d -exec chmod 755 {} +
find large_export -type f -exec chmod 644 {} +
COPYFILE_DISABLE=1 tar --exclude='.*' --exclude='large_export/local' --exclude='*.pyc' \
  --owner=0 --group=0 -czf "$out" large_export
echo "$out"
