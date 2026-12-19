#!/bin/bash
set -eu
umask 077
mkdir keys
cd keys
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=replay -days 1 -keyout ca.key -out ca.crt 2>/dev/null
for i in 0 1 2 3; do
 usage=serverAuth
 if [ "$i" = 0 ]; then usage=clientAuth; fi
 openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=node$i -keyout $i.key -out request 2>/dev/null
 printf 'subjectAltName=DNS:node%s\nextendedKeyUsage=%s\nbasicConstraints=CA:FALSE\n' "$i" "$usage" > extensions
 openssl x509 -req -in request -CA ca.crt -CAkey ca.key -set_serial $((i+1)) -days 1 -extfile extensions -out $i.crt 2>/dev/null
done
rm ca.key extensions request
