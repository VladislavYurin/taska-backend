#!/bin/sh
# Local E2E support only. No HSM handles, PINs, key material or credentials from the host.
set -eu
cd "$(dirname "$0")/../.."
mkdir -p target/owned-pkcs11
docker run --rm --cpus=1 --memory=256m --entrypoint sh -v "$PWD/target/owned-pkcs11:/out" eclipse-temurin:21-jre -ceu '
  cd /tmp
  apt-get -o Acquire::Retries=1 -o Acquire::http::Timeout=12 update -qq >/tmp/updates 2>&1 || { echo "Package index unavailable"; exit 1; }
  apt-get download libsofthsm2 softhsm2 >/tmp/downloads 2>&1 || { echo "SoftHSM unavailable"; exit 1; }
  for f in ./*.deb; do dpkg-deb -x "$f" /tmp/pkg; done
  cp /tmp/pkg/usr/bin/softhsm2-util /out
  cp -L "$(find /tmp/pkg -name libsofthsm2.so |head -1)" /out/libsofthsm2.so
  for f in /out/libsofthsm2.so /out/softhsm2-util; do if ldd "$f"|grep -q "not found"; then exit 1; fi; done
  /out/softhsm2-util --version
'
