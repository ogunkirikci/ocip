#!/usr/bin/env bash
set -euo pipefail
umask 077

if [[ $# -lt 1 || $# -gt 2 || ! -d "$1" || ( $# == 2 && "$2" != --with-envoy ) ]]; then
    echo "Usage: generate-certs.sh <empty-directory> [--with-envoy]" >&2
    exit 2
fi
cd -- "$1"
shopt -s nullglob dotglob
entries=(*)
if (( ${#entries[@]} != 0 )); then
    echo "Certificate directory must be empty" >&2
    exit 2
fi

create_ca() {
    local name=$1
    openssl req -new -x509 -newkey rsa:2048 -nodes -days 2 -batch \
        -subj "/CN=OCIP local $name" -keyout "$name.key" -out "$name.pem" \
        -addext "basicConstraints=critical,CA:TRUE" \
        -addext "keyUsage=critical,keyCertSign,cRLSign" \
        -addext "subjectKeyIdentifier=hash" >/dev/null 2>&1
}

create_leaf() {
    local name=$1 ca=$2 purpose=$3 san=$4
    openssl req -new -newkey rsa:2048 -nodes -batch -subj "/CN=$name" \
        -keyout "$name.key" -out "$name.csr" >/dev/null 2>&1
    cat > "$name.ext" <<EXT
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=$purpose
subjectKeyIdentifier=hash
authorityKeyIdentifier=keyid:always
subjectAltName=$san
EXT
    openssl x509 -req -in "$name.csr" -CA "$ca.pem" -CAkey "$ca.key" \
        -CAcreateserial -days 2 -extfile "$name.ext" -out "$name.pem" >/dev/null 2>&1
    rm -- "$name.csr" "$name.ext"
}

create_ca ca
create_ca untrusted-ca
create_leaf server ca serverAuth DNS:localhost,IP:127.0.0.1
create_leaf client-a ca clientAuth URI:spiffe://ocip.test/tenant/a
create_leaf client-b ca clientAuth URI:spiffe://ocip.test/tenant/b
create_leaf client-c ca clientAuth URI:spiffe://ocip.test/tenant/c
create_leaf client-unknown ca clientAuth URI:spiffe://ocip.test/tenant/unknown
create_leaf client-untrusted untrusted-ca clientAuth URI:spiffe://ocip.test/tenant/a

if [[ ${2:-} == --with-envoy ]]; then
    create_ca gateway-ca
    create_leaf envoy gateway-ca serverAuth DNS:envoy,DNS:localhost,IP:127.0.0.1
fi
