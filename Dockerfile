FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/piecesync .

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata \
    && adduser -D -u 10001 piecesync \
    && mkdir -p /data \
    && chown piecesync:piecesync /data
COPY --from=build /out/piecesync /usr/local/bin/piecesync
ENV PORT=10010 \
    DB_PATH=/data/piecesync.db
USER piecesync
VOLUME ["/data"]
EXPOSE 10010
ENTRYPOINT ["piecesync"]
