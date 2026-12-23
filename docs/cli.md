# 命令行参考

直接运行 `piyowa` 会读取当前目录的 `config.toml`，启动 HTTP 服务和联邦投递 worker。`-c` 或 `--config` 可以指定其他配置文件。用 `piyowa --help` 查看入口，用 `piyowa club unannounce --help` 查看具体命令的参数。

```sh
piyowa
piyowa -c /etc/piyowa/config.toml
```

下文以直接调用二进制为例。在已运行的 Compose 服务中，可执行 `docker compose exec piyowa piyowa status --json`。服务启动前，可用 `docker compose run --rm piyowa config check` 运行一次性命令。

## 配置、状态与迁移

| 命令 | 行为 |
| --- | --- |
| `piyowa config check` | 读取 TOML，校验配置和密码文件，校验成功后退出。 |
| `piyowa status [--json]` | 显示 schema、群、用户、关注、任务、待投递项、目标、黑名单和 DNS 缓存计数。`--json` 适合脚本读取。 |
| `piyowa migrate` | 显式初始化或升级 Piyowa 自身的数据库，并绑定实例身份。新库首次启动也会执行初始化。 |
| `piyowa migrate wxwclub --check` | 只读检查旧 MySQL 数据库、来源版本和各表行数。 |
| `piyowa migrate wxwclub --apply` | 在原库执行或续跑接管。执行前先停写并备份。[升级步骤](upgrade.md) |

## 群与转发

| 命令 | 行为 |
| --- | --- |
| `piyowa club list` | 按群 ID 分页。`--after ID` 或 `--before ID` 选择范围，`--order asc` 或 `--order desc` 选择顺序，`--limit N` 设置数量（默认 50，最多 500）。 |
| `piyowa club show <群名>` | 查看已存在群的资料及公钥。 |
| `piyowa club set <群名> <字段> <值>` | 立即设置 `nickname`、`summary`、`avatar`、`banner` 或 `infoname`。`infoname` 接受键和值均为字符串的 JSON 对象。 |
| `piyowa club clear <群名> <字段>` | 清除该群对应的覆盖值，恢复使用实例默认资料。 |
| `piyowa club publish <群名>` | 将群资料的 Update 排入投递队列，返回关注数和实际投递目标数。 |
| `piyowa club unannounce <群名> <原帖URL> [--apply]` | 默认预览匹配结果。加 `--apply` 撤回该群的单条转发，并向关注者发送引用原 Announce 的 Undo。 |

例如，先检查 `board` 是否转发过某篇帖子，再执行撤回。作者原帖和其他群的转发各自保留。

```sh
piyowa club unannounce board https://social.example/users/aya/statuses/42
piyowa club unannounce board https://social.example/users/aya/statuses/42 --apply
```

## 用户与关注

`<账号>` 可以使用 Actor URL 或 `@user@domain`。针对本地记录的操作需要该账号已被缓存，遇到同名绑定时可用 Actor URL 精确指定。

| 命令 | 行为 |
| --- | --- |
| `piyowa user fetch <账号>` | 从远端获取 Actor，更新收件箱与公钥，并报告 WebFinger 确认结果。 |
| `piyowa user confirm [--after ID] [--limit N]` | 分批核验未确认的账号和待确认的新 handle。改名通过 WebFinger 指回同一 Actor 后才替换旧绑定。`next_after` 可用于下一批。 |
| `piyowa user groups <账号>` | 列出该账号在本地关注的群。 |
| `piyowa follow add <账号> <群名>`、`piyowa follow remove <账号> <群名>` | 立即增减本地关注关系。 |
| `piyowa user delete <账号> [--apply]` | 预览删除该用户及关联记录的范围。执行时由各群向关注者和原作者的共享收件箱撤回转发，再清除本地账号。 |
| `piyowa user cleanup [--apply]` | 预览可清理的无引用用户，加 `--apply` 执行批量清理。 |

## 封禁与 CSV

`ban` 管理作者或来源域名的投稿和关注权限。`--club board,birds` 可以限定一个或多个群，省略时作用于全站。

按 handle 管理账号时需要已核验的 WebFinger 绑定。尚未确认的账号可用 Actor URI 操作。作者被封禁后，仍可通过签名 Delete 撤下自己已经发布的内容。

| 命令 | 行为 |
| --- | --- |
| `piyowa ban list` | 支持 `--type actor` 或 `--type host`、`--club` 和 `--limit`。 |
| `piyowa ban add <目标> [--club 群名] [--reason 原因] [--apply]` | 默认预览，`would_unfollow` 表示当前会命中的关注数。加 `--apply` 应用封禁，`unfollowed` 返回实际解除数。 |
| `piyowa ban remove <目标> [--club 群名]` | 立即移除对应范围的封禁。 |
| `piyowa ban export` | 向标准输出写入带 `target,type,clubs,reason` 表头的 CSV。 |
| `piyowa ban import <文件> [--apply]` | 校验 CSV 并预览，加 `--apply` 写入。容器内的路径需指向已挂载文件。 |

## 域名、队列与收件箱

这里的 `<目标>` 可填写具体收件箱 URL 或精确主机名。`blacklist` 控制向远端收件箱的投递。作者和域名的内容封禁由 `ban` 管理。

| 命令 | 行为 |
| --- | --- |
| `piyowa host show <主机名>`、`piyowa host delete <主机名> [--apply]` | 查看该主机的统计，或预览并删除该主机的用户和关联记录。 |
| `piyowa dns show <主机名>`、`piyowa dns refresh <主机名>` | 查看已有缓存，或通过配置的解析器主动刷新。 |
| `piyowa queue show <目标>`、`piyowa queue purge <目标> [--apply]` | 查看待投递项，或预览并清除匹配项。 |
| `piyowa endpoint show <目标>` | 查看目标的投递状态、失败计数和调度时间。 |
| `piyowa blacklist show <目标>` | 查看被停投目标的探活和恢复状态。 |
| `piyowa blacklist add <目标>` | 立即固定停投指定收件箱。按主机名操作时使用已知账号的共享收件箱。 |
| `piyowa blacklist probe <目标>` | 为已停投的目标安排探活。worker 探测成功并处理完旧积压后恢复投递。 |
