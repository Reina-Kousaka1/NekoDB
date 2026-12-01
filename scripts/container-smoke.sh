#!/usr/bin/env bash
set -euo pipefail

image=${1:?usage: container-smoke.sh <image>}
run_id=${GITHUB_RUN_ID:-local-$$}
run_attempt=${GITHUB_RUN_ATTEMPT:-1}
container="nekodb-smoke-${run_id}-${run_attempt}"
volume="nekodb-smoke-${run_id}-${run_attempt}"
backup_volume="nekodb-smoke-backups-${run_id}-${run_attempt}"
restore_volume="nekodb-smoke-restore-${run_id}-${run_attempt}"
secret_volume="nekodb-smoke-secrets-${run_id}-${run_attempt}"
network="nekodb-smoke-${run_id}-${run_attempt}"
temp_dir=$(mktemp -d)
chmod 700 "$temp_dir"
created_container=0
created_volume=0
created_backup_volume=0
created_restore_volume=0
created_secret_volume=0
created_network=0

cleanup() {
  if [ "$created_container" -eq 1 ]; then
    docker rm -f "$container" >/dev/null 2>&1 || true
  fi
  if [ "$created_volume" -eq 1 ]; then
    docker volume rm "$volume" >/dev/null 2>&1 || true
  fi
  if [ "$created_backup_volume" -eq 1 ]; then
    docker volume rm "$backup_volume" >/dev/null 2>&1 || true
  fi
  if [ "$created_restore_volume" -eq 1 ]; then
    docker volume rm "$restore_volume" >/dev/null 2>&1 || true
  fi
  if [ "$created_secret_volume" -eq 1 ]; then
    docker volume rm "$secret_volume" >/dev/null 2>&1 || true
  fi
  if [ "$created_network" -eq 1 ]; then
    docker network rm "$network" >/dev/null 2>&1 || true
  fi
  rm -rf "$temp_dir"
}
trap cleanup EXIT

create_ca() {
  local name=$1 subject=$2
  openssl req -x509 -newkey rsa:2048 -nodes \
    -keyout "$temp_dir/${name}.key" -out "$temp_dir/${name}.crt" \
    -days 2 -subj "$subject" \
    -addext 'basicConstraints=critical,CA:TRUE' \
    -addext 'keyUsage=critical,keyCertSign,cRLSign'
}

issue_certificate() {
  local name=$1 subject=$2 ca=$3 extensions=$4
  openssl req -new -newkey rsa:2048 -nodes \
    -keyout "$temp_dir/${name}.key" -out "$temp_dir/${name}.csr" \
    -subj "$subject"
  openssl x509 -req -in "$temp_dir/${name}.csr" \
    -CA "$temp_dir/${ca}.crt" -CAkey "$temp_dir/${ca}.key" \
    -CAcreateserial -out "$temp_dir/${name}.crt" -days 2 \
    -extfile "$temp_dir/${extensions}"
}

create_ca server-ca '/CN=NekoDB CI server CA'
create_ca client-ca '/CN=NekoDB CI client CA'

cat > "$temp_dir/server.ext" <<'EOF'
subjectAltName=DNS:nekodb.local
extendedKeyUsage=serverAuth
keyUsage=digitalSignature,keyEncipherment
EOF
cat > "$temp_dir/health.ext" <<'EOF'
subjectAltName=URI:spiffe://nekodb.local/apps/nekodb-health-local
extendedKeyUsage=clientAuth
keyUsage=digitalSignature
EOF
cat > "$temp_dir/app.ext" <<'EOF'
subjectAltName=URI:spiffe://nekodb.local/apps/nekotori-local
extendedKeyUsage=clientAuth
keyUsage=digitalSignature
EOF

issue_certificate server '/CN=nekodb.local' server-ca server.ext
issue_certificate health '/CN=nekodb-health-local' client-ca health.ext
issue_certificate app '/CN=nekotori-local' client-ca app.ext
head -c 32 /dev/urandom > "$temp_dir/master.key"
# Populate a private volume with files owned by the runtime UID. Bind-mounted
# host files keep host ownership and cannot reliably satisfy the runtime's
# private-file permission checks across Linux and Docker Desktop.

if docker volume inspect "$volume" >/dev/null 2>&1 ||
  docker volume inspect "$backup_volume" >/dev/null 2>&1 ||
  docker volume inspect "$restore_volume" >/dev/null 2>&1 ||
  docker volume inspect "$secret_volume" >/dev/null 2>&1 ||
  docker network inspect "$network" >/dev/null 2>&1 ||
  docker container inspect "$container" >/dev/null 2>&1; then
  echo 'Refusing to reuse pre-existing smoke-test resources.' >&2
  exit 1
fi
docker network create --internal "$network" >/dev/null
created_network=1
docker volume create "$volume" >/dev/null
created_volume=1
docker volume create "$backup_volume" >/dev/null
created_backup_volume=1
docker volume create "$restore_volume" >/dev/null
created_restore_volume=1
docker volume create "$secret_volume" >/dev/null
created_secret_volume=1
docker run --rm --restart=no --user 0:0 \
  --mount "type=volume,source=${secret_volume},target=/secrets" \
  --mount "type=bind,source=${temp_dir},target=/source,readonly" \
  --entrypoint /bin/sh golang:1.27.4-bookworm -ec '
    for name in master server.key health.key app.key; do
      source_name=$name
      if [ "$name" = master ]; then source_name=master.key; fi
      install -o 65532 -g 65532 -m 0400 "/source/$source_name" "/secrets/$name"
    done
    for name in server.crt client-ca.crt server-ca.crt health.crt app.crt; do
      install -o 65532 -g 65532 -m 0444 "/source/$name" "/secrets/$name"
    done'
docker run --detach --name "$container" --restart=no \
  --network "$network" \
  --mount "type=volume,source=${volume},target=/var/lib/nekodb" \
  --mount "type=volume,source=${backup_volume},target=/var/backups/nekodb" \
  --mount "type=volume,source=${secret_volume},target=/run/secrets,readonly" \
  --mount "type=bind,source=${PWD}/config/principals.docker.example.json,target=/etc/nekodb/principals.json,readonly" \
  --env NEKODB_LISTEN_ADDRESS=0.0.0.0:8721 \
  --env NEKODB_ALLOW_NON_LOOPBACK=true \
  --env NEKODB_DATA_FILE=/var/lib/nekodb/nekodb.wal \
  --env NEKODB_BACKUP_DIRECTORY=/var/backups/nekodb \
  --env NEKODB_BACKUP_INTERVAL=1h \
  --env NEKODB_BACKUP_RETAIN=2 \
  --env NEKODB_MASTER_KEY_FILE=/run/secrets/master \
  --env NEKODB_SERVER_CERT_FILE=/run/secrets/server.crt \
  --env NEKODB_SERVER_KEY_FILE=/run/secrets/server.key \
  --env NEKODB_CLIENT_CA_FILE=/run/secrets/client-ca.crt \
  --env NEKODB_PRINCIPALS_FILE=/etc/nekodb/principals.json \
  --env NEKODB_HEALTH_ADDRESS=127.0.0.1:8721 \
  --env NEKODB_HEALTH_SERVER_NAME=nekodb.local \
  --env NEKODB_HEALTH_CA_FILE=/run/secrets/server-ca.crt \
  --env NEKODB_HEALTH_CLIENT_CERT_FILE=/run/secrets/health.crt \
  --env NEKODB_HEALTH_CLIENT_KEY_FILE=/run/secrets/health.key \
  "$image" >/dev/null
created_container=1

wait_healthy() {
  for _ in $(seq 1 40); do
    health=$(docker inspect --format '{{.State.Health.Status}}' "$container" 2>/dev/null || true)
    if [ "$health" = healthy ]; then
      return 0
    fi
    state=$(docker inspect --format '{{.State.Status}}' "$container" 2>/dev/null || true)
    if [ "$state" != running ]; then
      docker logs "$container" || true
      return 1
    fi
    sleep 2
  done
  docker inspect "$container"
  docker logs "$container" || true
  return 1
}

wait_healthy
initial_backup=$(docker run --rm --restart=no \
  --mount "type=volume,source=${backup_volume},target=/backups,readonly" \
  --entrypoint /bin/sh golang:1.27.4-bookworm -ec '
    for _ in $(seq 1 30); do
      artifact=$(find /backups -maxdepth 1 -type f \
        -name "nekodb-gen-00000000000000000000-*.nekobak" -print -quit)
      if [ -n "$artifact" ]; then
        basename "$artifact"
        exit 0
      fi
      sleep 1
    done
    exit 1')
printf 'Initial scheduled backup verified: %s\n' "$initial_backup"

run_round_trip() {
  local expected_duplicate=$1
  local module_cache
  module_cache=$(go env GOMODCACHE)
  docker run --rm --network "$network" \
    --mount "type=bind,source=${PWD},target=/src,readonly" \
    --mount "type=volume,source=${secret_volume},target=/run/smoke,readonly" \
    --mount "type=bind,source=${module_cache},target=/go/pkg/mod,readonly" \
    --workdir /src \
    --env GOTOOLCHAIN=local \
    --env GOMODCACHE=/go/pkg/mod \
    --env GOPROXY=off \
    --env NEKODB_SMOKE_ADDRESS="${container}:8721" \
    --env NEKODB_SMOKE_CA_FILE=/run/smoke/server-ca.crt \
    --env NEKODB_SMOKE_CLIENT_CERT_FILE=/run/smoke/app.crt \
    --env NEKODB_SMOKE_CLIENT_KEY_FILE=/run/smoke/app.key \
    --env NEKODB_SMOKE_EXPECT_DUPLICATE="$expected_duplicate" \
    golang:1.27.4-bookworm \
    go test ./integration/containersmoke -run '^TestContainerRoundTrip$' -count=1
}
run_round_trip false

docker restart "$container" >/dev/null
wait_healthy
run_round_trip true

docker stop --time 15 "$container" >/dev/null
docker rm "$container" >/dev/null
created_container=0

stats=$(docker run --rm --restart=no \
  --mount "type=volume,source=${volume},target=/var/lib/nekodb" \
  --mount "type=volume,source=${secret_volume},target=/run/secrets,readonly" \
  --env NEKODB_MASTER_KEY_FILE=/run/secrets/master \
  --entrypoint /nekodb-admin "$image" \
  stats --store /var/lib/nekodb/nekodb.wal)
printf '%s\n' "$stats"
[[ $stats == *'sequence=1'* && $stats == *'live_keys=1/'* && $stats == *'receipts=1/'* && $stats == *'ready=true'* ]]

backup_result=$(docker run --rm --restart=no \
  --mount "type=volume,source=${volume},target=/var/lib/nekodb" \
  --mount "type=volume,source=${backup_volume},target=/var/backups/nekodb" \
  --mount "type=volume,source=${secret_volume},target=/run/secrets,readonly" \
  --env NEKODB_MASTER_KEY_FILE=/run/secrets/master \
  --entrypoint /nekodb-admin "$image" \
  backup-set --source /var/lib/nekodb/nekodb.wal \
  --directory /var/backups/nekodb --retain 2)
printf '%s\n' "$backup_result"
backup_id=$(sed -n 's/.*id=\([^ ]*\).*/\1/p' <<<"$backup_result")
backup_sequence=$(sed -n 's/.*sequence=\([0-9]*\).*/\1/p' <<<"$backup_result")
[[ -n $backup_id && $backup_sequence =~ ^[0-9]+$ ]]
backup_file=$(printf 'nekodb-gen-%020d-%s.nekobak' "$backup_sequence" "$backup_id")

docker run --rm --restart=no \
  --mount "type=volume,source=${backup_volume},target=/var/backups/nekodb,readonly" \
  --mount "type=volume,source=${secret_volume},target=/run/secrets,readonly" \
  --env NEKODB_MASTER_KEY_FILE=/run/secrets/master \
  --entrypoint /nekodb-admin "$image" \
  verify --backup "/var/backups/nekodb/$backup_file"

docker run --rm --restart=no \
  --mount "type=volume,source=${backup_volume},target=/var/backups/nekodb,readonly" \
  --mount "type=volume,source=${restore_volume},target=/var/lib/nekodb" \
  --mount "type=volume,source=${secret_volume},target=/run/secrets,readonly" \
  --env NEKODB_MASTER_KEY_FILE=/run/secrets/master \
  --entrypoint /nekodb-admin "$image" \
  restore --backup "/var/backups/nekodb/$backup_file" \
  --target /var/lib/nekodb/restored.wal

restored_stats=$(docker run --rm --restart=no \
  --mount "type=volume,source=${restore_volume},target=/var/lib/nekodb" \
  --mount "type=volume,source=${secret_volume},target=/run/secrets,readonly" \
  --env NEKODB_MASTER_KEY_FILE=/run/secrets/master \
  --entrypoint /nekodb-admin "$image" \
  stats --store /var/lib/nekodb/restored.wal)
printf '%s\n' "$restored_stats"
[[ $restored_stats == *'sequence=1'* && $restored_stats == *'live_keys=1/'* && $restored_stats == *'receipts=1/'* && $restored_stats == *'ready=true'* ]]
