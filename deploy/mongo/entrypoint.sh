#!/bin/sh
set -eu

keyfile=/data/configdb/keyfile
if [ ! -s "$keyfile" ]; then
  umask 177
  openssl rand -base64 756 > "$keyfile"
fi
chown mongodb:mongodb "$keyfile"
chmod 400 "$keyfile"

# Ensure /data/db is owned by mongodb user
chown -R mongodb:mongodb /data/db 2>/dev/null || true
chmod -R 777 /data/db 2>/dev/null || true

exec /usr/local/bin/docker-entrypoint.sh "$@"
