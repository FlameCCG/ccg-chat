# SQL 初始化与执行顺序

MySQL 容器挂载 `deploy/sql` 到 `/docker-entrypoint-initdb.d`，仅在空数据卷首次启动时按文件名顺序执行：

1. `wuid.sql`：WUID 发号器表（全局唯一）；
2. `user.sql`：用户表；
3. `social.sql`：好友、好友申请、群、群成员、群申请表及业务唯一索引；
4. `sail.sql`：Sail 配置中心说明。Sail v0.5.2 以 etcd 为存储，无 MySQL schema，该文件防止部署人员误以为 Sail schema 缺失。

Mongo 索引由 `deploy/mongo/init.js` 初始化（同样只在空数据卷首次启动时执行）：

- `chat_log(conversationId, sendTime)`
- `chat_log(sendId, clientMsgId)` 部分唯一索引（BUG-032 幂等约束）
- `conversation(conversationId)` 唯一
- `user_conversations(userId, conversationId)` 唯一（当前用户会话行式模型）

已有环境的升级需人工评审后执行等价的 `CREATE UNIQUE INDEX`/`createIndex` 迁移，不能直接依赖首次初始化脚本。
