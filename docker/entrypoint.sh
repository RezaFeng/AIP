#!/bin/sh
set -eu
umask 077
python /app/docker/preflight.py
exec "$@"
