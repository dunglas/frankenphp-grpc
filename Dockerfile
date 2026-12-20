FROM dunglas/frankenphp:1.14.1-builder AS builder

WORKDIR /src
COPY . .
RUN CGO_ENABLED=1 \
    CGO_CFLAGS="$(php-config --includes)" \
    CGO_LDFLAGS="$(php-config --ldflags) $(php-config --libs)" \
    go build -o /usr/local/bin/frankenphp-grpc-demo ./testdata

FROM dunglas/frankenphp:1.14.1
COPY --from=builder /usr/local/bin/frankenphp-grpc-demo /usr/local/bin/frankenphp-grpc-demo
COPY --from=builder /src/testdata /app/testdata
WORKDIR /app/testdata
ENTRYPOINT ["/usr/local/bin/frankenphp-grpc-demo"]
CMD ["run", "--config", "/app/testdata/Caddyfile", "--adapter", "caddyfile"]
