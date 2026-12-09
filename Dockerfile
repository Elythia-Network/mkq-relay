# syntax=docker/dockerfile:1
# base image は `<tag>@sha256:<digest>` で固定する。digest の更新 (公式 image の
# セキュリティ更新) は dependabot の PR で受ける (.github/dependabot.yml)。
# golang の tag の版は go.mod の go directive と揃えて人が上げる (ずれていると
# vulncheck workflow が落ちる。govulncheck が見るのは go.mod 側の Go なので)。
FROM golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# modernc.org/sqlite は pure Go なので CGO なしで静的バイナリにできる。
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/relay ./cmd/relay

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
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
