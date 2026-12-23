#!/usr/bin/env bash
# Generate isolated mTLS CA and SPIFFE certificates for jcellar testing.
# Never commit generated keys or certificates into git.
set -euo pipefail

OUT_DIR="${1:-./jcellar-certs}"
DOMAIN="${DOMAIN:-train}"
GROUP="${GROUP:-fs-exp}"
MDS_SAN="${MDS_SAN:-DNS:jcellar-mds,DNS:jcellar-mds.default.svc,IP:127.0.0.1}"
DAYS="${DAYS:-30}"

mkdir -p "$OUT_DIR"
umask 077

# CA
if [[ ! -f "$OUT_DIR/ca.key" ]]; then
  openssl ecparam -name prime256v1 -genkey -noout -out "$OUT_DIR/ca.key"
  openssl req -x509 -new -key "$OUT_DIR/ca.key" -sha256 -days "$DAYS" \
    -subj "/CN=jcellar-test-ca" -out "$OUT_DIR/ca.crt"
fi

issue() {
  local name="$1" uri="$2" eku="$3" san="$4"
  local ext="$OUT_DIR/${name}.ext"
  openssl ecparam -name prime256v1 -genkey -noout -out "$OUT_DIR/${name}.key"
  openssl req -new -key "$OUT_DIR/${name}.key" -subj "/CN=${name}" -out "$OUT_DIR/${name}.csr"
  cat >"$ext" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature
extendedKeyUsage=${eku}
subjectAltName=URI:${uri}${san:+,${san}}
EOF
  openssl x509 -req -in "$OUT_DIR/${name}.csr" \
    -CA "$OUT_DIR/ca.crt" -CAkey "$OUT_DIR/ca.key" -CAcreateserial \
    -out "$OUT_DIR/${name}.crt" -days "$DAYS" -sha256 -extfile "$ext"
  rm -f "$OUT_DIR/${name}.csr" "$ext"
}

issue "mds" "spiffe://${DOMAIN}/mds/${GROUP}" "serverAuth" "$MDS_SAN"

# Example: NODES="n1:IP:127.0.0.1 n2:IP:127.0.0.1"
for entry in ${NODES:-}; do
  id="${entry%%:*}"
  san="${entry#*:}"
  issue "node-${id}" "spiffe://${DOMAIN}/node/${id}" "serverAuth,clientAuth" "$san"
done

# Example: MOUNTS="m1 m2"
for id in ${MOUNTS:-}; do
  issue "mount-${id}" "spiffe://${DOMAIN}/mount/${id}" "clientAuth" ""
done

echo "generated certificates in $OUT_DIR (domain=${DOMAIN}, group=${GROUP})"
