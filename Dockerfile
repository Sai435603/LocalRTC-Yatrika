# syntax=docker/dockerfile:1.7
FROM golang:1.26-alpine AS builder

RUN apk add --no-cache git ca-certificates tzdata
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/api ./cmd/api \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/websocket ./cmd/websocket \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/importer ./cmd/importer \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/simulator ./cmd/simulator

FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata wget \
 && addgroup -S yatrika && adduser -S -G yatrika yatrika

WORKDIR /app
COPY --from=builder /out/ /app/bin/
COPY --from=builder /src/db/migrations /app/db/migrations
COPY --from=builder /src/configs /app/configs

USER yatrika

ENTRYPOINT ["/app/bin/api"]
