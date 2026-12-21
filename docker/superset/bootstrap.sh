#!/bin/bash
set -euo pipefail

: "${SUPERSET_ADMIN_USERNAME:?SUPERSET_ADMIN_USERNAME must be configured}"
: "${SUPERSET_ADMIN_PASSWORD:?SUPERSET_ADMIN_PASSWORD must be configured}"

case "${SUPERSET_ADMIN_USERNAME,,}" in
  admin|administrator|root|superset)
    echo "SUPERSET_ADMIN_USERNAME must not use a default or privileged name" >&2
    exit 1
    ;;
esac

if [[ ${#SUPERSET_ADMIN_PASSWORD} -lt 16 ]]; then
  echo "SUPERSET_ADMIN_PASSWORD must contain at least 16 characters" >&2
  exit 1
fi

case "${SUPERSET_ADMIN_PASSWORD,,}" in
  *change-this*|*replace-with*|*your_*|*example*|*password*|*admin*)
    echo "SUPERSET_ADMIN_PASSWORD must not contain a placeholder or default value" >&2
    exit 1
    ;;
esac

superset db upgrade

existing_users="$(superset fab list-users)"
if ! printf '%s\n' "$existing_users" | grep -Fq "username:$SUPERSET_ADMIN_USERNAME"; then
  superset fab create-admin \
    --username "$SUPERSET_ADMIN_USERNAME" \
    --firstname "${SUPERSET_ADMIN_FIRST_NAME:-AtmoSync}" \
    --lastname "${SUPERSET_ADMIN_LAST_NAME:-Admin}" \
    --email "${SUPERSET_ADMIN_EMAIL:-admin@atmosync.local}" \
    --password "$SUPERSET_ADMIN_PASSWORD"
fi

superset init
