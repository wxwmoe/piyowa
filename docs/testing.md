# 测试

在仓库根目录运行默认套件。构建环境需要 Rust、OpenSSL 和 libcurl 的开发文件。测试在临时目录创建 SQLite 数据库，在回环地址的随机端口启动刚构建的 `piyowa`。依赖已缓存时可以加 `--offline`。

```sh
cargo test --locked
```

可以单独运行一个场景，例如复查双群投稿、撤回和重投。

```sh
cargo test --locked --test contracts signed_replay_after_group_withdrawal
```

## 覆盖的行为

| 场景 | 检查内容 |
| --- | --- |
| 公开 HTTP | WebFinger、NodeInfo、群和系统账号、大小写、语言协商、HEAD、集合及错误响应。outbox 用相同时间戳的 0、1、20、21、40、41 条转发检查前后翻页。 |
| 入站和管理 | 独立生成 RSA 密钥并签署 HTTP 请求。重复关注、并发重投、按群预览和撤回、进程重启、作者删除均核对 outbox 以及持久化的待投递消息。另测编辑顺序、限额私信、单群封禁和带换行的 CSV 往返。 |
| 联邦报文 | 从 wxwClub 提取的 13 份 Create 报文由实际 inbox 处理，逐份核对正文、内容警告、原帖 ID、Announce 受众与收件地址。样本来自 Mastodon 4.3.22、Misskey 2026.3.2、GoToSocial 0.22.1 和 Pleroma 2.10.2。 |
| 出站传输 | 本机 HTTP 对端返回重定向、普通文档和投递回执，验证读取上限、最终响应头与 202 回执。 |
| 删除和重投 | 隔离对端验证首次取钥时销号收到 503、重投后完成销号，以及转送者换钥期间清理其缓存后仍能凭原作者证明确认帖删。另测取钥重试、转送销号、封禁后删帖，以及删帖与编辑或销号并发。群撤回、作者删帖或销号发生在 Announce 投递途中时，对端随后收到对应群签发的 Undo。 |
| 账号与通知清理 | 已缓存账号和两个首次请求并行回源期间销号、清理闲置账号期间提交投稿、管理员删号时直投原作者的 Undo、多群混合受理和过期私信，都核对最终记录或收件地址。 |
| 作者换钥 | 清理缓存后重投 Create 和 Follow。直达及转送销号覆盖源站提供新钥、返回 410 和返回 200 旧钥。分别把旧钥签署的 Mastodon 格式换钥通知、新钥签署的投稿，与 `user fetch` 交错执行。CLI 随后收到旧资料会报错，库中保留新钥。 |
| 全站封禁后换钥 | 换钥前发布的帖子继续显示在群 outbox。换钥后，新投稿和关注仍被拦截，作者的用户名和收件地址保持原值。新钥签署的销号会撤回此前的群转发。 |
| 数据接管 | 独立的 MySQL 套件覆盖 wxwClub 的 schema 7 和 8，包括待发销号和无效地址的预检、接管、重复执行和中断恢复。三种后端均验证原生 schema 1 的收件箱合并、历史空白、重试和停投状态，以及写版本标记失败时的队列回滚。 |

联邦报文保留了原始 JSON。回放时重新签署 HTTP 请求，将 GoToSocial 和 LitePub 的远程上下文引用展开为仓库里的固定副本。需要检查队列的场景会在测试库中预留收件地址的投递租约，使待发的 Accept、Announce 和 Undo 可以逐条核对。真实对端的时间线显示另由跨实例联测验证。[报文样本](../tests/fixtures/activitypub) · [HTTP 和数据库测试](../tests/contracts)

## PostgreSQL 与 MySQL

给每个后端准备一台一次性测试数据库服务，账户需要建库和删库权限。测试读取指定配置连接管理库，每个场景都会新建一个 `piyowa_test_<uuid>` 库，结束时删除该库。MySQL 的接管用例还需要在测试库中创建触发器，并使用服务器级的迁移锁。测试进程必须能直接连接配置里的地址。

例如为 PostgreSQL 准备 `pg-test.toml`。密码文件路径相对于这份配置。

```toml
[server]
origin = "https://local.example"

[database]
type = "postgres"
host = "postgres"
name = "postgres"
user = "postgres"
password_file = "pg-password"
ssl_mode = "disable"
```

MySQL 使用相同的配置结构。将 `type` 设为 `mysql`，填写对应的主机、数据库名、测试账户和密码文件。PostgreSQL 和 MySQL 都运行功能测试，MySQL 另外运行 wxwClub 旧库接管测试。

```sh
export PIYOWA_TEST_POSTGRES_CONFIG=/path/to/pg-test.toml
cargo test --locked --test contracts postgres_contracts -- --ignored --exact

export PIYOWA_TEST_MYSQL_CONFIG=/path/to/mysql-test.toml
cargo test --locked --test contracts mysql_contracts -- --ignored --exact
cargo test --locked --test contracts mysql_wxwclub_upgrade -- --ignored --exact
```

接管测试分别创建空库和含数据的旧库，检查原群密钥、旧转发 ID、待投递原文、重试次数、自增高水位和单群撤回。对 `activities.object` 仍使用 `ascii_general_ci` 的 schema 7，分别验证直接接管和旧版升级在修改 `users.actor` 后中断的情况。若该列定义异常，或 schema 8 仍使用 ASCII，预检和接管都应在创建目标表前拒绝。

恢复场景在复制 300 名作者后中断切换，再检查旧版本标记、竞争迁移锁和重新接管的结果。[旧库结构](../tests/fixtures/wxwclub) · [升级步骤](upgrade.md)
