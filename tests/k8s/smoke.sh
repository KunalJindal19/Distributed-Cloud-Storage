#!/usr/bin/env bash
# Smoke test of a deployment: every public endpoint, through the way users reach it (the Ingress).
# Run after every deployment (Jenkins does): tests/k8s/smoke.sh   (or: make k8s-smoke)
#
# Covers: health and the web pages; safe mode over; upload (chunking, 2 copies on different workers);
# an idempotent retry; download byte for byte with its ETag and content type; metadata read and
# PATCH without re-upload; listing; accounts (register, login, another account cannot see the
# object); errors (401, 404, 400); delete. Exit status 0 only if every check passed.
set -uo pipefail
cd "$(dirname "$0")"
source ./lib.sh
need curl jq

WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

say "Smoke test against $BASE_URL"

step "Reachability"
eq "GET /health" "$(status GET "$BASE_URL/health")" 200
eq "GET /app (web client)" "$(status GET "$BASE_URL/app")" 200
eq "GET /dashboard" "$(status GET "$BASE_URL/dashboard")" 200
# Behind the Ingress the worker protocol must be unreachable. A NodePort (CHECK_INTERNAL_HIDDEN=0)
# exposes every path of the controller, so the check does not apply there.
if [ "${CHECK_INTERNAL_HIDDEN:-1}" = 1 ]; then
    eq "the worker protocol is not exposed (/internal/workers/register)" \
       "$(status POST "$BASE_URL/internal/workers/register" -H 'Content-Type: application/json' -d '{}')" 404
fi
check "the cluster accepts writes (safe mode over, >= 2 workers ready)" wait_writable 180

step "Upload: a 3.5 MB object becomes 4 chunks with 2 copies each"
head -c 3500000 /dev/urandom > "$WORK/object.bin"
KEY="smoke-$(date +%s)-$RANDOM"
CREATED=$(curl -s -u "$ADMIN" -H "Idempotency-Key: $KEY" -w '\n%{http_code}' \
          -F "file=@$WORK/object.bin;type=application/x-smoke-test" \
          -F 'metadata={"suite":"smoke","owner":"jenkins"}' "$API/objects")
eq "POST /objects answers 201" "$(tail -n1 <<<"$CREATED")" 201
OBJ=$(sed '$d' <<<"$CREATED")
ID=$(jq -r '.object_id' <<<"$OBJ")
eq "size" "$(jq -r '.size' <<<"$OBJ")" 3500000
eq "chunk_count (1 MiB chunks)" "$(jq -r '.chunk_count' <<<"$OBJ")" 4
eq "last chunk is the remainder" "$(jq -r '.chunks[3].size' <<<"$OBJ")" $((3500000 - 3 * 1048576))
eq "object checksum is the SHA-256 of the file" "$(jq -r '.checksum' <<<"$OBJ")" "$(sha256 "$WORK/object.bin")"
check "every chunk has 2 copies on 2 different workers" \
      jq -e 'all(.chunks[]; [.locations[].worker_id] | (length == 2) and (unique | length == 2))' <<<"$OBJ"
eq "custom metadata stored" "$(jq -r '.custom_metadata.suite' <<<"$OBJ")" smoke

step "Idempotent retry"
REPLAY=$(curl -s -u "$ADMIN" -H "Idempotency-Key: $KEY" -w '\n%{http_code}' -F "file=@$WORK/object.bin" "$API/objects")
eq "the same key answers 200" "$(tail -n1 <<<"$REPLAY")" 200
eq "with the same object" "$(sed '$d' <<<"$REPLAY" | jq -r '.object_id')" "$ID"

step "Download"
HDRS=$(curl -s -u "$ADMIN" -D - -o "$WORK/download.bin" "$API/objects/$ID")
eq "bytes identical (SHA-256)" "$(sha256 "$WORK/download.bin")" "$(sha256 "$WORK/object.bin")"
check "ETag is the object's SHA-256" grep -qi "^etag: \"$(sha256 "$WORK/object.bin")\"" <<<"$HDRS"
check "Content-Type is the stored one" grep -qi '^content-type: application/x-smoke-test' <<<"$HDRS"

step "Metadata without re-upload"
PATCHED=$(curl -s -u "$ADMIN" -X PATCH -H 'Content-Type: application/json' \
          -d '{"suite":"smoke-patched","owner":null,"run":"'"$KEY"'"}' "$API/objects/$ID/metadata")
eq "a key changed" "$(jq -r '.custom_metadata.suite' <<<"$PATCHED")" smoke-patched
eq "a key removed (null)" "$(jq -r '.custom_metadata | has("owner")' <<<"$PATCHED")" false
eq "a key added" "$(jq -r '.custom_metadata.run' <<<"$PATCHED")" "$KEY"
eq "the data did not change" "$(jq -r '.checksum' <<<"$PATCHED")" "$(sha256 "$WORK/object.bin")"
eq "invalid metadata is 400" \
   "$(status PATCH "$API/objects/$ID/metadata" -u "$ADMIN" -H 'Content-Type: application/json' -d '{"bad key!":"x"}')" 400

step "Listing"
listed() { curl -sf -u "$ADMIN" "$API/objects?limit=500" | jq -e --arg id "$1" 'any(.items[]; .object_id == $id)'; }
check "the object is listed" listed "$ID"

step "Accounts and isolation"
EMAIL="smoke-$(date +%s)-$RANDOM@example.test"
PASS="smoke-password-$RANDOM"
eq "a new client can register" \
   "$(status POST "$API/auth/register" -H 'Content-Type: application/json' -d "{\"email\":\"$EMAIL\",\"password\":\"$PASS\"}")" 201
TOKEN=$(curl -s -X POST -H 'Content-Type: application/json' -d "{\"email\":\"$EMAIL\",\"password\":\"$PASS\"}" "$API/auth/login" | jq -r '.token')
check "and sign in (a session token)" test -n "$TOKEN" -a "$TOKEN" != null
eq "the client cannot read the admin's object (404)" \
   "$(status GET "$API/objects/$ID/metadata" -H "Authorization: Bearer $TOKEN")" 404
eq "the client's listing is empty" \
   "$(curl -s -H "Authorization: Bearer $TOKEN" "$API/objects" | jq -r '.total')" 0
eq "no credentials: 401" "$(status GET "$API/objects")" 401
eq "a client cannot read the cluster status (403)" \
   "$(status GET "$API/cluster/status" -H "Authorization: Bearer $TOKEN")" 403

step "Delete"
eq "DELETE answers 204" "$(status DELETE "$API/objects/$ID" -u "$ADMIN")" 204
eq "the object is gone (404)" "$(status GET "$API/objects/$ID" -u "$ADMIN")" 404
eq "an unknown object is 404" "$(status GET "$API/objects/00000000-0000-0000-0000-000000000000" -u "$ADMIN")" 404

summary
