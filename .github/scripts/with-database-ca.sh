#!/usr/bin/env bash
set -euo pipefail
if [[ -z "${DATABASE_CA_CERT:-}" ]]; then
  echo 'Missing DATABASE_CA_CERT repository secret' >&2
  exit 2
fi
mkdir -p Temp
umask 077
trap 'rm -f -- "$DATABASE_SSLROOTCERT"' EXIT
printf '%s\n' "$DATABASE_CA_CERT" > "$DATABASE_SSLROOTCERT"
unset DATABASE_CA_CERT
if ! openssl x509 -in "$DATABASE_SSLROOTCERT" -noout >/dev/null 2>&1; then
  echo 'DATABASE_CA_CERT must contain a PEM certificate' >&2
  exit 2
fi
"$@"
