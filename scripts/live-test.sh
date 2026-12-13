#!/usr/bin/env bash
# Runs tests/live.rs against throwaway servers in docker: InfluxDB 2 (Flux) and InfluxDB 3 Core
# (SQL), on localhost only, removed afterwards. Arguments go to the test binary (a test name,
# --nocapture).
#
# Environment: V2_IMAGE (default influxdb:2.7), V3_IMAGE (influxdb:3-core), V2_PORT (18086),
# V3_PORT (18181).
set -euo pipefail

v2_image=${V2_IMAGE:-influxdb:2.7}
v3_image=${V3_IMAGE:-influxdb:3-core}
v2_port=${V2_PORT:-18086}
v3_port=${V3_PORT:-18181}
name=influx-query-live-$$

cleanup() {
    docker rm -f "$name-v2" "$name-v3" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Waits until GET $1 (with the header $3, if any) answers an HTTP status matching $2.
wait_for() {
    local status

    for _ in $(seq 1 90); do
        status=$(curl -s -o /dev/null -w '%{http_code}' ${3:+-H "$3"} "$1" || true)
        [[ $status =~ $2 ]] && return 0
        sleep 1
    done
    echo "$1 did not answer $2 in time" >&2
    return 1
}

docker run -d --name "$name-v2" -p "127.0.0.1:$v2_port:8086" \
    -e DOCKER_INFLUXDB_INIT_MODE=setup \
    -e DOCKER_INFLUXDB_INIT_USERNAME=live \
    -e DOCKER_INFLUXDB_INIT_PASSWORD=live-password \
    -e DOCKER_INFLUXDB_INIT_ORG=live \
    -e DOCKER_INFLUXDB_INIT_BUCKET=live \
    -e DOCKER_INFLUXDB_INIT_ADMIN_TOKEN=live-token \
    "$v2_image" >/dev/null
docker run -d --name "$name-v3" -p "127.0.0.1:$v3_port:8181" \
    "$v3_image" influxdb3 serve --node-id live --object-store memory >/dev/null

# InfluxDB 2 is set up once its organization answers; InfluxDB 3 asks for a token from the start.
wait_for "http://127.0.0.1:$v2_port/api/v2/buckets?org=live" '^200$' 'Authorization: Token live-token'
wait_for "http://127.0.0.1:$v3_port/health" '^(200|401)$'
v3_token=$(docker exec "$name-v3" influxdb3 create token --admin | grep -o 'apiv3_[A-Za-z0-9_-]*' | head -n 1)
[[ -n $v3_token ]] || {
    echo "no admin token from InfluxDB 3" >&2
    exit 1
}

export INFLUX_V2_URL=http://127.0.0.1:$v2_port INFLUX_V2_ORG=live INFLUX_V2_TOKEN=live-token
export INFLUX_V2_BUCKET=live
export INFLUX_V3_URL=http://127.0.0.1:$v3_port INFLUX_V3_TOKEN=$v3_token INFLUX_V3_DATABASE=live

cargo test --all-features --test live -- --ignored "$@"
