# 配置

Piyowa 默认读取当前工作目录的 `config.toml`。Compose 中的路径为 `/config/config.toml`。修改后先用 `piyowa config check` 校验，再重启服务。可从仓库模板复制一份。[配置模板](../config.example.toml)

## 服务与实例

| 字段 | 用途 |
| --- | --- |
| `server.origin` | 必填。实例的 HTTPS 来源，含域名及可选端口，例如 `https://clubs.example:8443`。群 Actor 和 WebFinger 用它生成公开标识。 |
| `server.listen` | HTTP 监听地址，默认 `0.0.0.0:8080`。 |
| `server.name`、`server.description` | 首页和 NodeInfo 展示的站点名称与简介。 |
| `server.default_locale` | 语言协商的默认值为 `en`。可用 `en`、`ja`、`zh-CN`、`zh-TW`、`zh-HK`。 |
| `instance.timezone` | 群页显示时间使用的 IANA 时区，默认 `UTC`，例如 `Asia/Hong_Kong`。 |
| `instance.data_path`、`instance.database_connections` | 持久目录默认 `/data`，数据库连接池上限默认 16。 |
| `site.maintainer.name`、`site.maintainer.email` | 首页及 NodeInfo 显示的可选维护者资料。 |

## 数据库

`[database]` 的 `type` 可选 `postgres`、`mysql`、`sqlite`，默认 `postgres`。PostgreSQL 与 MySQL 都填写 `host`、`name`、`user`，并从 `password`、`password_file` 中选择一种。密码文件的相对路径从 TOML 所在目录解析，可直接写入带特殊字符的数据库密码。

| 后端 | 默认端口 | `ssl_mode` |
| --- | --- | --- |
| PostgreSQL | 5432 | `disable`、`allow`、`prefer`（默认）、`require`、`verify-ca`、`verify-full` |
| MySQL | 3306 | `disable`、`prefer`（默认）、`require`、`verify-ca`、`verify-full` |

SQLite 只需下面的配置，默认数据库文件为 `/data/piyowa.db`。修改 `instance.data_path` 会同步改变默认文件位置，也可通过 `database.path` 显式指定文件。

```toml
[database]
type = "sqlite"
```

## 群、投稿和通知

`groups.open_registration` 控制自动建群，`create_limit_per_hour` 为每小时建群额度，`reserved_names` 保留指定群名。`system_name` 默认为 `system`，用于发送系统通知。升级实例时沿用旧系统账号的群名。

同一群可以有多条 `[[groups.rules]]`。每条填写 `group`、`type`、`window_hours` 和 `limit`，命中额度时按声明顺序处理。`user` 按作者计数，`club` 按群计数，`site` 按作者的共享收件箱计数，`dupl` 按同一作者的相同正文计数。

`[profiles]` 的 `nickname`、`summary`、`avatar`、`banner` 为群资料默认值。模板支持 `:club_name:`、`:local_domain:` 及 `[profiles.substitutions]` 中的自定义替换。单群资料通过 `piyowa club set` 覆盖。[群管理](cli.md#群与转发)

`notices.enabled` 控制系统私信。`limit_per_user_24h` 默认每人每天 20 条，`retention_days` 默认保留 30 天，设为 0 可关闭按天清理。

## 投递与日志

`[delivery.concurrency]` 分别配置 `follow`、`notice`、`announce`、`relay` 的并发数，默认各 2。`delivery.inbox_concurrency` 默认 16，`delivery.proof_concurrency` 默认 2。名额用尽时收件端返回 HTTP 503，发送方可稍后重试。`delivery.probe` 默认为 1，设为 0 可停用自动探活。

`federation.verify_inbox` 默认启用入站 HTTP 验签。`federation.relay_limit_bytes` 控制原作者活动转送的正文大小，默认 524288 字节。

`network.connect_timeout_seconds` 默认 3 秒，`network.timeout_seconds` 默认 15 秒。`[[network.doh]]` 可按顺序列出 HTTPS 解析器，每项填写 `url`，有固定连接地址时可设置 `addresses` 数组。

需要出站代理时设置 `[network.proxy]` 的 `url`、`scope` 和 `mode`。`scope` 可选 `federation`、`doh`、`all`，`mode` 可选 `proxy-only`、`proxy-first`、`direct-first`。

`logging.level` 默认 `info`。`logging.output` 可取 `stderr`（默认）、`stdout` 或 `file`。选择 `file` 时，服务按 UTC 日期写入 `<data_path>/logs/piyowa-YYYY-MM-DD.log`，`logging.retention_days` 默认 30。
