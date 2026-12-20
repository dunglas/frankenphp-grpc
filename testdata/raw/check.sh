#!/bin/sh
set -eu

root=$(dirname "$(dirname "$(dirname "$(realpath "$0")")")")
network="frankenphp-grpc-check-$$"
raw="$network-raw"
greeter="$network-greeter"
tmp=$(mktemp -d)
mkdir "$tmp/cases"
network_created=false
raw_created=false
greeter_created=false
cleanup() {
    if "$raw_created"; then docker rm -f "$raw" >/dev/null || :; fi
    if "$greeter_created"; then docker rm -f "$greeter" >/dev/null || :; fi
    if "$network_created"; then docker network rm "$network" >/dev/null || :; fi
    rm -rf "$tmp"
}
trap cleanup EXIT

docker build -f "$root/testdata/raw/Dockerfile" -t frankenphp-grpc-spike:check "$root"
docker network create "$network" >/dev/null
network_created=true
docker run -d --name "$raw" --network "$network" --entrypoint /usr/local/bin/greeter frankenphp-grpc-spike:check run --config /app/testdata/raw/Caddyfile --adapter caddyfile >/dev/null
raw_created=true
docker run -d --name "$greeter" --network "$network" --entrypoint /usr/local/bin/greeter frankenphp-grpc-spike:check run --config /app/testdata/Caddyfile --adapter caddyfile >/dev/null
greeter_created=true

deadline=$(($(date +%s) + 60))
for container in "$raw" "$greeter"; do
    until docker exec "$container" php -r 'exit(@fsockopen("127.0.0.1", 50051) ? 0 : 1);'; do
        if [ "$(date +%s)" -ge "$deadline" ]; then
            echo "server $container did not become ready" >&2
            docker logs "$container" >&2
            exit 1
        fi
        sleep 1
    done
done

grpcurl() {
    docker run --rm --network "$network" -v "$root/testdata/raw:/protos:ro" -v "$tmp/cases:/cases:ro" fullstorydev/grpcurl:v1.9.3 "$@"
}

grpcurl -plaintext -d '{"name":"World"}' "$greeter:50051" helloworld.Greeter/SayHello | grep -q 'Hello, World'
grpcurl -plaintext -import-path /protos -proto /protos/spike.proto \
    -H 'Authorization: Bearer spike' -H 'Idempotency: first' -H 'Idempotency: second' \
    -d '{"title":"test","choice":"CHOICE_SECOND","small":-2147483648,"large":"9223372036854775807","enabled":true,"decimal":1.25,"binary":"AP+A","labels":["one","two"],"nested":{"value":"nested"},"optionalValue":"","timestamp":"2025-01-01T00:00:00Z"}' \
    "$raw:50051" spike.Echo/Call > "$tmp/response"
docker run --rm -i --entrypoint php frankenphp-grpc-spike:check -r '
$v = json_decode(stream_get_contents(STDIN), true, 512, JSON_THROW_ON_ERROR);
$expected = ["title" => "test: Bearer spike first,second calls=1", "choice" => "CHOICE_SECOND", "small" => -2147483648, "large" => "9223372036854775807", "enabled" => true, "decimal" => 1.25, "binary" => "AP+A", "labels" => ["one", "two"], "nested" => ["value" => "nested"], "optionalValue" => "", "timestamp" => "2025-01-01T00:00:00Z"];
if ($v !== $expected) { fwrite(STDERR, "round trip mismatch\n"); exit(1); }
' < "$tmp/response"

if grpcurl -plaintext -import-path /protos -proto /protos/spike.proto -proto /protos/google/rpc/error_details.proto \
    -d '{}' "$raw:50051" spike.Echo/Call > "$tmp/error" 2>&1; then exit 1; fi
grep -q 'Code: InvalidArgument' "$tmp/error"
grep -q 'google.rpc.BadRequest' "$tmp/error"
grep -q '"field": "title"' "$tmp/error"
grep -q '"description": "required"' "$tmp/error"

if grpcurl -plaintext -import-path /protos -proto /protos/spike.proto \
    -d '{"title":"missing auth"}' "$raw:50051" spike.Echo/Call > "$tmp/error" 2>&1; then exit 1; fi
grep -q 'Code: Unauthenticated' "$tmp/error"

if grpcurl -plaintext -import-path /protos -proto /protos/spike.proto \
    -d '{"title":"throw"}' "$raw:50051" spike.Echo/Call > "$tmp/error" 2>&1; then exit 1; fi
grep -q 'Code: Internal' "$tmp/error"
grep -q 'Message: invalid PHP response' "$tmp/error"
grpcurl -plaintext -import-path /protos -proto /protos/spike.proto \
    -H 'authorization: Bearer spike' -d '{"title":"after"}' "$raw:50051" spike.Echo/Call | grep -q 'after: Bearer spike  calls=5'
if grpcurl -plaintext -import-path /protos -proto /protos/spike.proto \
    -d '{"title":"bad response"}' "$raw:50051" spike.Echo/Call > "$tmp/error" 2>&1; then exit 1; fi
grep -q 'Code: Internal' "$tmp/error"
grep -q 'Message: invalid PHP response' "$tmp/error"
cat > "$tmp/cases/unknown.proto" <<'EOF'
syntax = "proto3";
package unknown;
service Echo { rpc Call (Message) returns (Message); }
message Message { bytes title = 1; }
EOF
if grpcurl -plaintext -import-path /cases -proto /cases/unknown.proto \
    -d '{"title":"/w=="}' "$raw:50051" unknown.Echo/Call > "$tmp/error" 2>&1; then exit 1; fi
grep -q 'Code: Unimplemented' "$tmp/error" || { cat "$tmp/error" >&2; exit 1; }
for title in 'bad code' 'bad status' 'bad error'; do
    if grpcurl -plaintext -import-path /protos -proto /protos/spike.proto \
        -d "{\"title\":\"$title\"}" "$raw:50051" spike.Echo/Call > "$tmp/error" 2>&1; then exit 1; fi
    grep -q 'Code: Internal' "$tmp/error"
done
grpcurl -v -plaintext -import-path /protos -proto /protos/spike.proto \
    -H 'authorization: Bearer spike' -d '{"title":"headers"}' "$raw:50051" spike.Echo/Call > "$tmp/metadata"
grep -q '^x-header: one' "$tmp/metadata"
grep -q '^x-header: two' "$tmp/metadata"
grep -q '^x-trailer: done' "$tmp/metadata"
docker logs "$raw" > "$tmp/log" 2>&1
grep -q 'spike exception' "$tmp/log"
grep -q 'invalid PHP response.*spike.Echo/Call.*bool' "$tmp/log"
grep -q 'invalid PHP error.*spike.Echo/Call.*reason' "$tmp/log"
grep -q 'invalid PHP status.*spike.Echo/Call.*reason' "$tmp/log"
echo 'Greeter, binary round trip, metadata, status details, exception recovery, unknown method and invalid envelopes passed'
