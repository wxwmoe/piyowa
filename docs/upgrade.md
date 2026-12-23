# 从 wxwClub 升级

Piyowa 可以原地接管 wxwClub 的 MySQL 数据库，支持旧 schema 7 和 8。升级沿用群 Actor URL、用户名拼写、密钥和历史转发标识，已有关注者仍使用原来的地址。

## 核对配置和备份

1. 执行 `sh ./build.sh` 构建 Piyowa 镜像，准备 `config.toml`，将 `[database]` 指向旧 MySQL 数据库。核对系统群名、注册策略、投稿规则和默认群资料。[部署说明](deployment.md) · [配置说明](configuration.md)
2. 将 `server.origin` 设为旧实例已经对外发布的 HTTPS 来源，保留显式端口。已有群是 `https://ovo.st/club/board` 时，填写 `https://ovo.st`。
3. 备份旧配置和数据库，并在独立数据库演练还原。核对群数、关注数、队列数以及群公钥指纹。切换前停止旧服务的写入，再保留最后一份一致备份。

旧服务仍在线时可以执行只读预检，核对识别的 schema、各表行数、历史收件箱地址和待转送的销号活动。

```sh
docker compose run --rm piyowa config check
docker compose run --rm piyowa migrate wxwclub --check
```

## 接管与切换

如果 `state` 为 `blocked`，预检以非零状态退出。`unverifiable_actor_deletes` 列出缺少作者公钥的待发销号任务数、投递数、不同收件箱数和第一条旧任务 ID。可按该 ID 核对旧库的 `tasks.tid` 和 `queues.tid`。先暂停旧站收件，再核查这些任务的来源与处理结果。无法确认来源的任务应由管理员明确处置。

`invalid_endpoint` 标出第一处无法转换的收件箱地址，包含源表、列名及定位该行的主键。升级按旧发送器实际使用的 URL 解析历史值，首尾空白和片段会自动清除。若预检报告地址错误，在停写后核实并修正对应源行，再执行预检，直到 `state` 为 `checked`。`--apply` 会在创建目标表和复制批次前重复这两项检查。

暂停旧 HTTP、worker 和管理端对原库的所有写入，然后执行迁移。若迁移中断，维持停写并用相同配置再次执行 `--apply`，已完成的批次可以续跑。

```sh
docker compose run --rm piyowa migrate wxwclub --apply
docker compose up -d
docker compose exec piyowa piyowa status --json
```

确认迁移报告的 `state` 为 `active`、Piyowa 的 schema 为 2、各业务计数符合预期，再将原域名的反向代理切到新服务。可用已有群的 WebFinger、Actor 公钥和 outbox 核对切换前后的联邦身份。等价收件箱的待投递项按任务合并，因此队列数可能减少。

成功接管后，旧库的版本标记会阻止 wxwClub 继续写入。要恢复旧程序，需要停止 Piyowa，并将 MySQL 恢复到切换前的备份。

已有 Piyowa schema 1 实例应先停止旧进程并备份数据库，再用新程序执行 `piyowa migrate` 或直接启动。升级先核查历史地址并准备附加表，再在同一事务内合并重复投递、保留退避和停投状态并启用 schema 2。如果这一步中断，队列和版本标记会一起回滚。已有群、Actor、帖子 URL 和待发送报文沿用原值。

MySQL 上的转送证明表使用 InnoDB，通过外键随任务删除。若旧表使用 MyISAM，迁移会转换引擎，保留与现有转送报文摘要相符的证明，并补上级联外键。
