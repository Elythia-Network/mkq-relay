# syntax=docker/dockerfile:1
FROM golang:1.27.4-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# modernc.org/sqlite は pure Go なので CGO なしで静的バイナリにできる。
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/relay ./cmd/relay

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/relay /usr/local/bin/relay
ENV RELAY_DB_PATH=/data/relay.db \
    RELAY_KEY_PATH=/data/actor.pem \
    RELAY_LISTEN=:8080 \
    RELAY_METRICS_LISTEN=:9090
VOLUME ["/data"]
EXPOSE 8080 9090
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/relay"]
CMD ["serve"]
