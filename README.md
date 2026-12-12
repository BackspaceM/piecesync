# PieceSync · 辅种工作台

基于 pieces-hash 的 PT 跨站辅种工具：读取下载器里已完成的本地种子，向各站点查询相同 pieces-hash 的种子，命中后把该站种子注入下载器，复用本地数据直接做种。

- 站点分三种模式：标准 NexusPHP 站从下拉列表选中后只填 Passkey；HDWing 选对应模式填 Passkey；其他站点用自定义 API 配置请求方法、鉴权和字段映射。内置 20+ 常见站点的接口地址
- 多站点并发查询时只注入第一个命中的站点，避免同一资源重复加入下载器
- 查询（hash）与下载（dl）分属两条限速队列，各自设置速率、并发和退避。站点可单独覆盖，留空则继承全局
- 不轮询下载器，扫描与注入都是按需短连接
- 注入始终使用源种子的数据目录；跨主机时用下载器设置里的 pathFrom → pathTo 重映射
- SQLite 存储，账户密码用 bcrypt 哈希；站点 passkey 在接口中掩码显示，导出的配置含原文（用于备份）
- 中文界面，深色主题

## 在 LXC 上直接运行（无需 Docker）

程序是纯 Go 静态二进制（CGO 关闭），不依赖任何系统库。`dist/` 目录已提供 `linux-amd64` 与 `linux-arm64` 两个版本，在 LXC 内执行 `uname -m` 确认架构（x86_64 → amd64，aarch64 → arm64）。

```bash
# 1. 在 Mac 上拷贝二进制（二选一，按架构）
scp dist/piecesync-linux-amd64 root@10.0.0.13:/opt/piecesync/piecesync
# scp dist/piecesync-linux-arm64 root@10.0.0.13:/opt/piecesync/piecesync
scp dist/piecesync.service dist/start.sh root@10.0.0.13:/opt/piecesync/
```

```bash
# 2. 在 LXC 内
cd /opt/piecesync && chmod +x piecesync start.sh

# 有 systemd：
cp piecesync.service /etc/systemd/system/
systemctl daemon-reload && systemctl enable --now piecesync
systemctl status piecesync

# 没有 systemd：
./start.sh
# 开机自启可加一条 cron：@reboot /opt/piecesync/start.sh
```

浏览器打开 `http://10.0.0.13:10010`，首次访问创建管理员账户。数据库文件在 `/opt/piecesync/piecesync.db`，备份时拷贝它或使用界面里的「导出配置」。

## 在 Docker 中部署

要求：主机已安装 docker 与 docker compose 插件。镜像已发布到 Docker Hub，开箱即用，无需构建。

把 `docker-compose.yml` 放到任意目录（如 `/opt/piecesync`）后执行：

```bash
cd /opt/piecesync
docker compose up -d
```

默认监听 `10010` 端口，浏览器打开 `http://10.0.0.13:10010`，首次访问会引导创建管理员账户（账户保存在容器内 SQLite 数据库，卷 `piecesync-data` 持久化）。

不用 compose 也可以（按需追加 `-v 宿主机种子目录:容器内目录:ro`）：

```bash
docker run -d --name piecesync --restart unless-stopped \
  -p 10010:10010 -v piecesync-data:/data \
  -v /volume1/docker/transmission/config/torrents:/torrents/tr:ro \
  -e PUID=10001 -e PGID=10001 -e TZ=Asia/Shanghai \
  backspacem/piecesync:latest
```

### 挂载下载器的种子目录

程序靠读取下载器本地的 `.torrent` 文件计算 pieces-hash。下载器跑在宿主机或别的容器里时，要把它的种子文件夹挂进 PieceSync 容器（只读 `:ro` 即可），并在 PieceSync 的下载器设置里把「种子目录」填成**容器内的路径**：

| 下载器 | 宿主机上的种子目录 | 是否必须挂载 |
| --- | --- | --- |
| Transmission | 配置目录下的 `torrents/` | **必须**——RPC 不提供导出，不挂就无法扫描 |
| qBittorrent | 配置目录下的 `BT_backup/` | 可选——Web API 可直接导出，此目录仅作兜底 |
| Deluge | 配置目录下的 `state/` | 可选——JSON-RPC 可直接导出，此目录仅作兜底 |

例如上表 Transmission 挂到容器内 `/torrents/tr`，那么在 PieceSync 的该下载器设置里「种子目录」就要填 `/torrents/tr`。compose 文件里已给出三种目录的挂载示例，取消注释并改成自己的实际路径即可。

注入走下载器 API，不写这些目录；跨主机/跨容器时若下载器报告的数据路径与它实际能访问的不同，用下载器设置里的 `pathFrom → pathTo` 做前缀替换。

### 环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PORT` | `10010` | 监听端口 |
| `DB_PATH` | `/data/piecesync.db` | SQLite 数据库路径 |
| `TZ` | 跟随容器 | 时区，建议 `Asia/Shanghai` |
| `PUID` | `10001` | 运行进程的 uid，见下方说明 |
| `PGID` | `10001` | 运行进程的 gid，见下方说明 |

容器以 root 启动，启动时按 `PUID`/`PGID` 调整内置用户、把 `/data` 属主改成该用户，再降权运行主程序。这样挂载卷属主不匹配也不会出现 SQLite 打不开数据库的问题。在 NAS 上建议填你在 NAS 里的用户 uid/gid（可用 `id 用户名` 查询），与下载器容器保持一致，读它的种子目录更顺畅。镜像支持 LinuxServer.io 风格的 `PUID`/`PGID`，用法和其他容器一样。

### 更新

```bash
cd /opt/piecesync
docker compose pull
docker compose up -d
```

数据都在 `piecesync-data` 卷里，重建容器不丢配置与账户。

## 本地运行（开发）

```bash
go build -o piecesync .
PORT=10010 DB_PATH=piecesync.db ./piecesync
```

## 使用顺序

1. **下载器**：接入 qBittorrent（Web API v2）、Transmission（RPC）或 Deluge（Web API / JSON-RPC），点「测试连接」确认可达；按需配置跳过校验、注入后暂停。路径前缀替换只在下载器与数据不在同一挂载点时填写。每个下载器都可以填写本机可读的种子目录：qBittorrent 是配置目录下的 `BT_backup/`，Deluge 是 `state/`，两者优先通过 API 导出 .torrent、该目录仅作兜底；Transmission 是配置目录下的 `torrents/`，RPC 不提供导出，必须把该目录挂载或同步到本机并填入此处才能作为扫描来源。注入始终走下载器 API。
2. **站点配置**：选「接口类型」——
   - **标准 PT 站**：从「选择站点」下拉选中你的站点（内置 20+ 常见 NexusPHP 站，接口地址自动填好），只填 Passkey 即可保存；列表外的站点按 `https://域名/api/pieces-hash` 格式手填接口地址。
   - **HDWing**：接口地址自动填好，只填 Passkey。
   - **自定义 API**（高级）：才需要配置请求方法 / 鉴权 / 请求体模板 / 响应字段映射，可用样例响应测试。
   判断站点是否支持：浏览器访问 `https://域名/api/pieces-hash`，返回 405 表示支持，404 表示不支持。
3. **辅种策略**：设置扫描 cron（5 段表达式，服务端到点自动扫描）、最小体积、排除关键词、分类/标签模板与通知渠道，点「保存」生效。
4. **辅种任务**：左侧选择扫描来源（全部启用的下载器或指定某一个）后点「立即扫描」；任务会依次经过 计算哈希 → 站点查询 → 匹配 → 下载种子 → 注入做种。列表可按下载器来源 + 状态（全部 / 进行中 / 做种中 / 未匹配 / 已暂停 / 失败）组合过滤，点开任意任务可查看每步时间线与 pieces-hash。

被站点限速（429 或配置的关键词）时，该站点的队列进入指数退避，任务自动重排，其他站点不受影响。

## 目录结构

- `main.go` 路由与静态资源
- `auth.go` 会话 / 角色 / 审计
- `state.go` 状态与各资源的 HTTP 接口
- `engine.go` 扫描、队列、查询、注入、通知
- `downloaders.go` qBittorrent / Transmission / Deluge 客户端实现
- `siteapi.go` 站点 API 请求与三种接口模式适配
- `torrent.go` torrent 解析与 pieces-hash 计算
- `cron.go` 5 段 cron 解析
- `index.html` / `theme.css` 前端（编译进二进制）
