# 部署 Piyowa

## Docker Compose

在仓库根目录运行 `sh ./build.sh` 构建镜像。脚本从 Cargo.toml 读取版本，同时生成 `wxwmoe/piyowa:0.0.1` 和 `wxwmoe/piyowa:latest`。传入 `--no-cache` 可重新构建所有镜像层。Compose 使用本机的版本标签。Piyowa 在一个进程内运行 HTTP、联邦投递和维护任务。[构建脚本](../build.sh) · [Compose 文件](../compose.yaml)

首次部署时准备配置和数据目录。Linux 上应用容器以 UID/GID `10001:10001` 运行。

```sh
sh ./build.sh
mkdir -p config
install -d -o 10001 -g 10001 data
test -e config/config.toml || cp config.example.toml config/config.toml
```

在 `config/config.toml` 中把 `server.origin` 设为实例对外公布的 HTTPS 地址。Compose 将 `./config` 只读挂载到 `/config`，将 `./data` 挂载到 `/data`。[配置说明](configuration.md)

### 使用随附的 PostgreSQL

配置模板已指向 Compose 中的 `postgres` 服务。生成密码文件，确保应用和 PostgreSQL 容器都能读取。启用 `postgres` profile 后，Compose 等数据库通过健康检查才启动应用。数据库写入独立卷。

```sh
mkdir -p config/secrets
test -s config/secrets/postgres-password || openssl rand -hex 32 > config/secrets/postgres-password
docker compose run --rm piyowa config check
docker compose --profile postgres up -d
docker compose exec piyowa piyowa status
```

要一起停止应用和随附数据库，执行 `docker compose --profile postgres down`。数据库保存在命名卷中。

### 使用 SQLite 或已有数据库

填写对应的 `[database]`。SQLite 使用 `/data`，已有 MySQL 或 PostgreSQL 需能从应用容器访问。默认 Compose 只启动 Piyowa。

```sh
docker compose run --rm piyowa config check
docker compose up -d
```

## Nginx 反向代理

Compose 将应用端口映射到宿主机的 `127.0.0.1:8080`。在对外提供 HTTPS 的 Nginx 虚拟主机中保留原始 Host 和请求路径，以便联邦客户端验证签名。

```nginx
location / {
    proxy_pass http://127.0.0.1:8080;
    proxy_set_header Host $http_host;
    proxy_set_header X-Forwarded-Proto $scheme;
}
```

启动后可访问首页和 `/.well-known/nodeinfo`。默认开启自动建群，首次访问 `https://clubs.example/club/board` 即可创建 `board` 群。请将示例域名换成自己的实例域名。[群组指南](usage.md)

运行日志用 `docker compose logs -f piyowa` 查看，停止应用用 `docker compose stop piyowa`。Compose 为在途投递预留 45 秒的停机宽限期。

## 直接运行二进制

从含 `config.toml` 的目录执行 `piyowa`，或用 `-c` 指定配置路径。应用需要能写入配置指定的数据目录。首次启动会初始化空数据库，旧 wxwClub 数据库需要先显式接管。[wxwClub 升级](upgrade.md)

```sh
piyowa
```

同一二进制也提供状态查询、群管理和投递诊断。[命令行参考](cli.md)
