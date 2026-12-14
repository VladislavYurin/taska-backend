#!/bin/sh
# TAS-561: SoftHSM token for FREE eligibility on the stand.
# Runs as root inside eclipse-temurin:21-jre, the base of the tenant-service image, with
#   <root>/tenant-hsm     -> /run/hsm       (read-write)
#   <root>/tenant-service -> /run/identity  (read-only; hsm.pin and java.security from native_ops.py init)
# Model: scripts/harness/prepare_owned_softhsm.sh and init_owned_softhsm.sh, with stand paths.
# An existing token is never re-created or modified: losing its key blocks FREE for good.
# No PIN, SO-PIN or key material is printed.
set -eu
HSM=/run/hsm
ID=/run/identity
GID=${TASKA_NATIVE_GID:-2561}
ALIAS=taska-free-eligibility-v1
export SOFTHSM2_CONF="$HSM/softhsm2.conf"
export JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=1 -XX:TieredStopAtLevel=1 -Xmx96m"
for f in "$SOFTHSM2_CONF" "$HSM/taskafree.cfg" "$ID/hsm.pin" "$ID/java.security"; do
  [ -f "$f" ] || { echo "Missing $f: run native_ops.py init first"; exit 1; }
done
umask 077
mode=${TASKA_FREE_KEY_MODE:-verify}
proof=/proof/v1.hmac
[ -d /proof ] && [ -f /check/FreeKeyCheck.class ] || { echo 'Update ops.compose.yml first'; exit 1; }
rm -f /proof/verified
valid_hmac() {
  [ -f "$1" ] && [ "$(wc -c < "$1")" -eq 65 ] && grep -Eq '^[0-9a-f]{64}$' "$1"
}
case "$mode" in
  verify) valid_hmac "$proof" || { echo 'Missing or invalid FREE reference: restore backup'; exit 1; } ;;
  create|adopt) [ ! -e "$proof" ] || { echo 'Already enrolled; use verify'; exit 1; } ;;
  *) exit 1 ;;
esac
if [ -z "$(ls -A "$HSM/tokens")" ]; then
  [ "$mode" = create ] || { echo 'Missing FREE token: restore backup'; exit 1; }
else
  [ "$mode" != create ] || { echo 'Refusing to replace existing token'; exit 1; }
fi
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
util=

# 1. Library: refresh it from the packages of this base image, so it matches the tenant image.
if (cd "$tmp" && apt-get -o Acquire::Retries=2 -o Acquire::http::Timeout=20 update -qq >"$tmp/update.log" 2>&1 \
    && apt-get download libsofthsm2 softhsm2 >"$tmp/download.log" 2>&1); then
  for f in "$tmp"/*.deb; do dpkg-deb -x "$f" "$tmp/pkg"; done
  lib=$(find "$tmp/pkg" -name libsofthsm2.so | head -1)
  util="$tmp/pkg/usr/bin/softhsm2-util"
  [ -n "$lib" ] && [ -x "$util" ] || { echo 'SoftHSM package layout not recognised'; exit 1; }
  for f in "$lib" "$util"; do
    if ldd "$f" | grep -q 'not found'; then echo 'SoftHSM does not link against this base image'; exit 1; fi
  done
  install -d -m 0750 -o 0 -g "$GID" "$HSM/lib"
  cp -L "$lib" "$HSM/lib/.libsofthsm2.so.new"
  chown 0:"$GID" "$HSM/lib/.libsofthsm2.so.new"
  chmod 0750 "$HSM/lib/.libsofthsm2.so.new"
  mv -f "$HSM/lib/.libsofthsm2.so.new" "$HSM/lib/libsofthsm2.so"
  echo "SoftHSM library installed: $("$util" --version)"
elif [ -f "$HSM/lib/libsofthsm2.so" ]; then
  echo 'Package index unavailable; keeping the installed SoftHSM library'
else
  echo 'Package index unavailable and no SoftHSM library installed'; exit 1
fi

# 2. Token: initialise only an empty token directory.
install -d -m 2770 -o 0 -g "$GID" "$HSM/tokens"
if [ -z "$(ls -A "$HSM/tokens")" ]; then
  [ -n "$util" ] || { echo 'No softhsm2-util available to initialise a new token'; exit 1; }
  so=$(head -c 18 /dev/urandom | base64)
  pin=$(tr -d '\n' < "$ID/hsm.pin")
  "$util" --module "$HSM/lib/libsofthsm2.so" --init-token --free --label taska-free-stage \
    --so-pin "$so" --pin "$pin" >"$tmp/init.log" 2>&1 || { echo 'Token setup failed'; exit 1; }
  unset so pin
  token=created
else
  token=kept
fi

# 3. Key: generate only when the token logs in and the alias is absent.
list() {
  keytool -list -storetype PKCS11 -keystore NONE -providerName SunPKCS11-TaskaFree \
    -J-Djava.security.properties="$ID/java.security" -storepass:file "$ID/hsm.pin" >"$tmp/list.log" 2>&1
}
list || { echo 'PKCS#11 login failed: check hsm.pin against the existing token (nothing was changed)'; exit 1; }
if ! grep -q "$ALIAS" "$tmp/list.log"; then
  [ "$mode" = create ] && [ "$token" = created ] || { echo 'Missing FREE alias: restore backup'; exit 1; }
  keytool -genseckey -keyalg HmacSHA256 -keysize 256 -storetype PKCS11 -keystore NONE -alias "$ALIAS" \
    -addprovider SunPKCS11 -providerarg "$HSM/taskafree.cfg" -storepass:file "$ID/hsm.pin" \
    >"$tmp/genkey.log" 2>&1 || { echo 'FREE key generation failed'; exit 1; }
  list && grep -q "$ALIAS" "$tmp/list.log" || { echo 'FREE key not visible after generation'; exit 1; }
  key=created
else
  key=kept
fi

# 4. SoftHSM writes 0600/0700 files for the creating uid; tenant-service reads them via group 2561.
chown -R 0:"$GID" "$HSM/tokens"
find "$HSM/tokens" -type d -exec chmod 2770 {} +
find "$HSM/tokens" -type f -exec chmod 0660 {} +
# Match tenant-service's JRE, provider, group and non-root access.
install -d -m 0700 -o 999 -g "$GID" "$tmp/result"
chgrp "$GID" "$tmp"
chmod 0710 "$tmp"
setpriv --reuid=999 --regid="$GID" --clear-groups java -Djava.security.properties="$ID/java.security" \
  -cp /check FreeKeyCheck "$tmp/result/actual" >"$tmp/check.log" 2>&1 || { echo 'FREE HMAC failed'; exit 1; }
valid_hmac "$tmp/result/actual" || exit 1
if [ "$mode" != verify ]; then
  (set -C; cat "$tmp/result/actual" > "$proof")
fi
cmp -s "$tmp/result/actual" "$proof" || { echo 'FREE HMAC changed: restore backup'; exit 1; }
# Bind the receipt to this reference, provider and token, outside tenant-service's mount.
(cd / && sha256sum proof/v1.hmac run/identity/hsm.pin run/identity/java.security run/hsm/lib/libsofthsm2.so \
  run/hsm/softhsm2.conf run/hsm/taskafree.cfg run/hsm/tokens/*/*.object) > /proof/verified.new
mv /proof/verified.new /proof/verified
echo "SoftHSM token $token, key $ALIAS $key, HMAC verified"
