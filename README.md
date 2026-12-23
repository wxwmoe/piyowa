# Piyowa

<div align="center">

[群组指南](docs/usage.md)　·　[部署](docs/deployment.md)　·　[配置](docs/configuration.md)　·　[命令行](docs/cli.md)　·　[升级](docs/upgrade.md)　·　[测试](docs/testing.md)

</div>

A simple social groups compatible with ActivityPub.

> 项目仍在开发阶段，不建议用在生产环境 ...

## 特性

- 支持 PostgreSQL、MySQL 和 SQLite 数据库
- 兼容 WebFinger 查找、ActivityPub 群组互操作
- 个性化群组主页，可自定义昵称、头像、横幅和简介
- 一帖多投、按群组撤回，同步原帖编辑、投票更新和删除
- 群组投稿限流、多语言私信提醒，支持按群组或全站封禁
- 投递队列自动重试，持续失败进入黑名单并定期探测恢复

## 版权声明

> (> ʌ <) 都看到这了，点个 Star 吧 ~

**互操作参考**

- [Mastodon / AGPL-3.0](https://github.com/mastodon/mastodon)
- [Misskey / AGPL-3.0](https://github.com/misskey-dev/misskey)
- [Pleroma / AGPL-3.0](https://git.pleroma.social/pleroma/pleroma)
- [GoToSocial / AGPL-3.0](https://codeberg.org/superseriousbusiness/gotosocial)

**主要依赖**

- [tokio / MIT](https://github.com/tokio-rs/tokio)
- [axum / MIT](https://github.com/tokio-rs/axum)
- [sqlx / MIT OR Apache-2.0](https://github.com/launchbadge/sqlx)
- [ssi-json-ld、ssi-rdf / Apache-2.0](https://github.com/spruceid/ssi)
- [clap / MIT OR Apache-2.0](https://github.com/clap-rs/clap)

**引用资源**

- [wxwClub / MIT](https://github.com/wxwmoe/wxwClub)
- [ActivityStreams](https://www.w3.org/ns/activitystreams.jsonld)
- [Identity v1](https://github.com/web-payments/web-payments.org/blob/master/contexts/identity-v1.jsonld)

###### 引用的项目与相关依赖保留各自的版权及许可证

MIT © wxw.moe
