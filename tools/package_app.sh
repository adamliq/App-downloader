#!/usr/bin/env bash
# Build an installable Splunk app package: dist/large_export-<version>.spl
# (a .spl is a gzipped tar; Splunk Cloud's "Upload App" and Splunk Enterprise accept it).
set -euo pipefail
cd "$(dirname "$0")/.."
conf=large_export/default/app.conf
version=$(sed -n '/^\[launcher\]/,/^\[/s/^version *= *//p' "$conf" | head -1)
id_version=$(sed -n '/^\[id\]/,/^\[/s/^version *= *//p' "$conf" | head -1)
manifest_version=$(sed -n 's/.*"version": *"\([^"]*\)".*/\1/p' large_export/app.manifest | head -1)
js_version=$(sed -n "s/.*var VERSION = '\([^']*\)'.*/\1/p" large_export/appserver/static/large_export.js | head -1)
for v in "$id_version" "$manifest_version" "$js_version"; do
  if [ "$v" != "$version" ]; then
    echo "version mismatch: app.conf [launcher]=$version [id]=$id_version, app.manifest=$manifest_version, large_export.js=$js_version" >&2
    exit 1
  fi
done
mkdir -p dist
out="dist/large_export-${version}.spl"
# Splunk Cloud vetting rejects hidden files, local/ config and odd file modes.
find large_export -type d -exec chmod 755 {} +
find large_export -type f -exec chmod 644 {} +
COPYFILE_DISABLE=1 tar --exclude='.*' --exclude='large_export/local' --exclude='large_export/metadata/local.meta' --exclude='*.pyc' \
  --owner=0 --group=0 -czf "$out" large_export
echo "$out"
