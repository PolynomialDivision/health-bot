#!/bin/sh
set -e
chown -R healthbot:healthbot /app/store /app/keys /app/config 2>/dev/null || true
exec gosu healthbot "$@"
