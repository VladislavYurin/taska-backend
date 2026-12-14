#!/bin/sh
# Only run in a disposable, offline JRE container. /fixture comes from prepare_owned_softhsm.sh.
set -eu
[ ! -e /run/hsm ] && [ ! -e /proof ] && [ ! -e /run/identity ] || exit 1
mkdir -p /run/hsm/tokens /run/identity /proof
cp /check/*.conf /check/*.cfg /run/hsm/
cp /check/java.security /run/identity/
head -c 18 /dev/urandom | base64 > /run/identity/hsm.pin
chown -R 0:2561 /run/hsm /run/identity
chmod 640 /run/identity/*
# Substitute only package acquisition for an offline test.
sed '/^# 1\. Library/,/^# 2\. Token/c\
install -d -m 0750 -o 0 -g "$GID" "$HSM/lib"\
install -m 0750 -o 0 -g "$GID" /fixture/libsofthsm2.so "$HSM/lib/libsofthsm2.so"\
util=/fixture/softhsm2-util' /src/hsm.sh > /tmp/verify.sh
verify() { TASKA_FREE_KEY_MODE="$1" sh /tmp/verify.sh; }
reject() { if verify "$1"; then exit 1; fi; test ! -f /proof/verified; }
reject verify
verify create
cp /proof/v1.hmac /tmp/baseline
verify verify
cmp /tmp/baseline /proof/v1.hmac
reject create
mv /proof/v1.hmac /tmp/ref
verify adopt
cmp /tmp/ref /proof/v1.hmac
echo invalid > /proof/v1.hmac
reject verify
printf '%064d\n' 0 > /proof/v1.hmac
reject verify
cp /tmp/ref /proof/v1.hmac
mv /run/hsm/tokens /tmp/original
mkdir /run/hsm/tokens
reject verify
rmdir /run/hsm/tokens
mv /tmp/original /run/hsm/tokens
verify verify
export SOFTHSM2_CONF=/run/hsm/softhsm2.conf
keytool -delete -alias taska-free-eligibility-v1 -storetype PKCS11 -keystore NONE \
    -providerName SunPKCS11-TaskaFree -J-Djava.security.properties=/run/identity/java.security \
    -storepass:file /run/identity/hsm.pin
reject verify
echo 'SoftHSM integration OK'
