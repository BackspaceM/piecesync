FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
# 国内构建环境用 goproxy.cn，海外可用 --build-arg GOPROXY=https://proxy.golang.org,direct 覆盖
ARG GOPROXY=https://goproxy.cn,direct
RUN GOPROXY=$GOPROXY go mod download
COPY . .
RUN CGO_ENABLED=0 GOPROXY=$GOPROXY go build -trimpath -ldflags="-s -w" -o /out/piecesync .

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
