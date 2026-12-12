FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
# 国内构建环境用 goproxy.cn，海外可用 --build-arg GOPROXY=https://proxy.golang.org,direct 覆盖
ARG GOPROXY=https://goproxy.cn,direct
RUN GOPROXY=$GOPROXY go mod download
COPY . .
RUN CGO_ENABLED=0 GOPROXY=$GOPROXY go build -trimpath -ldflags="-s -w" -o /out/piecesync .

FROM alpine:3.20
# shadow 提供 usermod/groupmod，su-exec 用于降权运行主进程
RUN apk add --no-cache ca-certificates tzdata shadow su-exec \
    && addgroup -g 10001 piecesync \
    && adduser -D -u 10001 -G piecesync piecesync \
    && mkdir -p /data \
    && chown piecesync:piecesync /data
COPY --from=build /out/piecesync /usr/local/bin/piecesync
COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh
ENV PORT=10010 \
    DB_PATH=/data/piecesync.db \
    PUID=10001 \
    PGID=10001
# 容器以 root 启动，由 entrypoint 按 PUID/PGID 调整用户并降权运行
VOLUME ["/data"]
EXPOSE 10010
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
