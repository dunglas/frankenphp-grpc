FROM dunglas/frankenphp:1.14.1-builder AS builder
COPY --from=composer:2.11.4 /usr/bin/composer /usr/bin/composer

WORKDIR /src
COPY . .
RUN CGO_ENABLED=1 \
    CGO_CFLAGS="$(php-config --includes)" \
    CGO_LDFLAGS="$(php-config --ldflags) $(php-config --libs)" \
    go build -o /usr/local/bin/greeter ./testdata
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev unzip && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /src/testdata/raw/generated \
    && protoc -I /src/testdata/raw --php_out=/src/testdata/raw/generated /src/testdata/raw/spike.proto \
    && composer install --working-dir=/src/testdata/raw --no-dev --no-interaction

FROM dunglas/frankenphp:1.14.1
COPY --from=builder /usr/local/bin/greeter /usr/local/bin/greeter
COPY --from=builder /src/testdata /app/testdata
WORKDIR /app/testdata
ENTRYPOINT ["/usr/local/bin/greeter"]
CMD ["run", "--config", "/app/testdata/Caddyfile", "--adapter", "caddyfile"]
