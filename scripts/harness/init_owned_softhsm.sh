#!/bin/sh
# Run only inside a single-use fixture container. No external HSM access.
set -eu
mkdir -p /owned/tokens
umask 077
export JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=1 -XX:TieredStopAtLevel=1 -Xmx96m"
export SOFTHSM2_CONF=/owned/token.conf
printf 'directories.tokendir = /owned/tokens\nobjectstore.backend = file\nlog.level = ERROR\n' > /owned/token.conf
printf 'name = TaskaFree\nlibrary = /owned/libsofthsm2.so\nslotListIndex = 0\nattributes(generate,CKO_SECRET_KEY,*) = {\n CKA_TOKEN = true\n CKA_SIGN = true\n CKA_SENSITIVE = true\n CKA_EXTRACTABLE = false\n}\n' > /owned/taskafree.cfg
head -c 18 /dev/urandom|base64 > /owned/pin
so=$(head -c 18 /dev/urandom |base64)
pin=$(cat /owned/pin)
/owned/softhsm2-util --module /owned/libsofthsm2.so --init-token --free --label taska-free-fixture --so-pin "$so" --pin "$pin" >/tmp/init 2>&1 || { echo "Token setup failed";exit 1; }
keytool -genseckey -keyalg HmacSHA256 -keysize 256 -storetype PKCS11 -keystore NONE -alias taska-free-eligibility-v1 -addprovider SunPKCS11 -providerarg /owned/taskafree.cfg -storepass:file /owned/pin >/tmp/setup 2>&1 || { echo 'Owned key generation failed';exit 1; }
printf 'security.provider.13=SunPKCS11 /owned/taskafree.cfg\n' > /owned/java.security
keytool -list -storetype PKCS11 -keystore NONE -providerName SunPKCS11-TaskaFree -J-Djava.security.properties=/owned/java.security -storepass:file /owned/pin >/tmp/check 2>&1 || { echo 'Owned PKCS11 login failed';exit 1; }
grep -q taska-free-eligibility-v1 /tmp/check && echo 'Isolated PKCS11 fixture ready'
