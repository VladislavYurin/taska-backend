#!/bin/sh
# Offline backup only. Never removes or recreates source volumes.
set -eu
umask 077
mode=${1:?classic or native}
volumes='pg_auth_data pg_project_data pg_workflow_data pg_issue_data pg_notification_data pg_admin_data oauth-db-data'
case $mode in
  classic) ;;
  native) volumes="$volumes pg_tenant_data pg_billing_data" ;;
  *) exit 2 ;;
esac
project=taska-backend-ocrjz9
for v in $volumes; do
    docker volume inspect "${project}_$v" >/dev/null
    running=$(docker ps -q --filter "volume=${project}_$v")
    [ -z "$running" ] || { echo "Still in use: $v" >&2; exit 1; }
done
install -d -m 0700 /srv/taska-archive
dir=$(mktemp -d "/srv/taska-archive/$(date -u +%Y%m%dT%H%M%SZ)-$mode-XXXXXXXX")
echo "Archive directory: $dir"
cd "$dir"
set -C
for v in $volumes; do
    docker volume inspect "${project}_$v" >/dev/null
    docker run --rm --network none -v "${project}_$v:/db:ro" alpine:3.20 \
        sh -ec 'test -s /db/PG_VERSION && test -s /db/global/pg_control && tar czf - -C /db .' > "$v.tgz"
    gzip -t "$v.tgz"
    tar -tzf "$v.tgz" ./PG_VERSION ./global/pg_control >/dev/null
done
sha256sum ./*.tgz > SHA256SUMS
sha256sum -c SHA256SUMS
echo "Verified $mode database backup: $dir"
