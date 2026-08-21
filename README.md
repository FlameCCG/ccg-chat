# CCG-Chat 分布式即时通讯系统

<div align="center">

[![Go Version](https://img.shields.io/badge/Go-1.25.0-00ADD8?style=flat-square&logo=go)](https://go.dev/)
[![Framework](https://img.shields.io/badge/go--zero-v1.8.4-blue?style=flat-square)](https://github.com/zeromicro/go-zero)
[![Architecture](https://img.shields.io/badge/Architecture-Microservices%20%7C%20EDA-green?style=flat-square)](#-系统架构)
[![License](https://img.shields.io/badge/License-MIT-orange?style=flat-square)](./LICENSE)

**CCG-Chat** 是一套基于 **Go 1.25.0** 与 **go-zero (v1.8.4)** 微服务框架构建的高性能、分布式即时通讯（IM）系统。系统采用事件驱动架构（EDA），专为大规模单聊与万人超大群聊场景设计，具备三段式消息确认、单会话严格保序、分布式幂等去重、慢连接背压隔离以及全链路可观测性等生产级特性。

</div>

---

## 📋 目录

- [🌟 核心特性](#-核心特性)
- [🏗️ 系统架构](#️-系统架构)
  - [1. 核心消息链路 (三段式确认与异步扇出)](#1-核心消息链路-三段式确认与异步扇出)
  - [2. 会话保序与幂等设计](#2-会话保序与幂等设计)
  - [3. 万人群聊与版本快照同步](#3-万人群聊与版本快照同步)
  - [4. 在线状态与连接管理](#4-在线状态与连接管理)
- [🛠️ 技术栈清单](#️-技术栈清单)
- [📂 代码结构全景目录](#-代码结构全景目录)
  - [微服务应用 (apps/)](#微服务应用-apps)
  - [公共基础设施包 (pkg/)](#公共基础设施包-pkg)
  - [部署与脚本 (deploy/ & components/)](#部署与脚本-deploy--components)
  - [压测与基准工具 (cmd/)](#压测与基准工具-cmd)
- [🔌 服务拓扑、端口与通信契约](#-服务拓扑端口与通信契约)
  - [1. 内部服务与端口映射](#1-内部服务与端口映射)
  - [2. Kafka 核心主题 (Topic)](#2-kafka-核心主题-topic)
  - [3. 数据库与存储模型](#3-数据库与存储模型)
- [🚀 快速开始与本地运行](#-快速开始与本地运行)
  - [环境准备](#环境准备)
  - [1. 启动基础设施中间件](#1-启动基础设施中间件)
  - [2. 初始化数据库与索引](#2-初始化数据库与索引)
  - [3. 启动所有微服务](#3-启动所有微服务)
- [⚡ 高并发压测验证](#-高并发压测验证)
- [📜 代码生成指令](#-代码生成指令)

---

## 🌟 核心特性

- **三段式消息确认协议**：
  - `conversation.accepted`：网关接收并成功写入 Kafka 命令队列（客户端快速获得发送确认，降低端到端阻塞）。
  - `conversation.persisted`：Task 消费服务完成 MongoDB 原子序号分配与持久化后回写确认。
  - `push`：网关通过内存拓扑快照将消息实时投递至目标用户/群成员连接。
- **单会话严格保序与全局递增**：
  - 基于 MongoDB 单会话原子自增序列（`currentSeq`），确保每个会话内的消息拥有单调连续的序号。
  - 客户端根据 `seq` 连续性即可完成丢包检测与差量补拉。
- **分布式全链路幂等**：
  - 客户端携带 `clientMsgId`，结合网关/消费端双层内存 LRU 去重与 MongoDB `(sendId, clientMsgId)` 局部唯一索引，彻底杜绝重复消息。
  - HTTP 接口与 gRPC 拦截器提供基于 Redis 分布式锁的统一幂等保护（`Idempotency-Key`）。
- **万人群聊高并发扇出**：
  - 群成员版本机制（`groups.member_version`）与增量订阅机制，实现百万级群消息秒级扩散。
  - 动态订阅同步与懒加载机制，避免大群全量加载带来的惊群效应。
- **慢连接背压隔离与保护**：
  - 每个 WebSocket 连接独占受限的出向缓冲区（Outbound Queue），对于读取缓慢的阻塞客户端实施自适应熔断踢除，防止慢客户端拖垮网关内存或阻塞正常连接。
- **独立键滑动窗口在线状态**：
  - 基于 Redis `online:user:{uid}` 独立键与滑动 TTL 窗口，配合原子 Lua 脚本实现连接与心跳刷新，避免单点 Hash 膨胀与崩溃残留失效。
- **全链路可观测性**：
  - 集成 OpenTelemetry / Jaeger 分布式链路追踪（贯穿 HTTP、gRPC、WebSocket、Kafka、MongoDB、MySQL、Redis）。
  - 导出细粒度 Prometheus 业务与运行时指标，配备 Grafana 监控大盘与 ELK 日志搜集体系。

---

## 🏗️ 系统架构

### 1. 核心消息链路 (三段式确认与异步扇出)

下图展示了从用户发送消息到全员接收的完整生命周期：

```mermaid
sequenceDiagram
    autonumber
    actor A as 发送方客户端
    participant WS as IM WS 网关
    participant K as Kafka 消息队列
    participant T as Task 消费服务
    participant M as MongoDB 副本集
    actor B as 接收方客户端

    A->>WS: 发送聊天数据帧 (conversation.chat)
    Note over WS: 鉴权校验 / 频控限流 / 去重检查
    WS->>K: 写入聊天命令 (im.chat.command.v1)
    WS-->>A: 即时返回接收回执 (conversation.accepted)

    K->>T: 异步消费 ChatCommand
    Note over T: 校验群成员资格与版本 (缓存/RPC)
    T->>M: 原子递增 seq 并落库持久化 (chat_log)
    T->>M: 更新发送方已读游标与最新会话
    T->>K: 写入分发事件 (im.delivery.v1)

    K->>WS: 网关节点消费 DeliveryEvent
    WS-->>A: 回写落库确认 (conversation.persisted)
    Note over WS: 匹配目标连接或群成员快照
    WS-->>B: 并发扇出实时推送 (push)
```

---

### 2. 会话保序与幂等设计

1. **单会话严格递增序列号（Seq）**：
   - 消息落库时，在 MongoDB 的 `conversation` 文档上通过 `$inc: { currentSeq: 1 }` 原子分配自增序号。
   - 所有写入消息与发送方最新游标均与该原子序号绑定，杜绝并发乱序。
2. **多级去重机制**：
   - **客户端防重**：客户端为每条消息生成全局唯一 `clientMsgId`。
   - **网关/消费层缓存**：基于内存 `clientDeduper` 记录短期内的 `(sendId, clientMsgId)` 映射。
   - **数据库防重**：MongoDB 在 `chat_log` 上建立 `(sendId, clientMsgId)` 唯一复合索引，即使重试冲突也能优雅识别并返回已有记录。
3. **已读游标前进（Read Cursor Advancement）**：
   - 客户端触发 `conversation.markRead`，消费端使用 `$max: { lastReadSeq: targetSeq }` 更新已读位置，避免旧游标覆盖新游标。

---

### 3. 万人群聊与版本快照同步

针对万人大群场景的高并发广播难题，系统采用了**版本驱动的群组状态同步**：

- **群版本号 (`member_version`)**：每次群成员发生变动（加群、退群、踢人），MySQL 中递增群版本号，并向 Kafka 发布 `social.group.membership.v1` 变更事件。
- **网关本地群快照**：WS 网关在内存维护群连接列表与版本号。收到投递事件时，若本地快照版本落后，则触发轻量级按需刷新（`reloadGroup`），确保扇出目标精准。
- **背压与慢连接保护**：群消息向数千连接分发时，采用非阻塞的缓冲通道投递；若某连接处理积压超时，主动断开慢客户端，保障集群整体吞吐量。

---

### 4. 在线状态与连接管理

- **独立键模型**：Redis 存储前缀为 `online:user:{uid}`，值为 `sessionID|timestamp`，键自带 TTL（默认 90s）。
- **心跳保活**：客户端定期发送 Ping 帧，网关通过 Lua 脚本原子刷新对应会话的 Redis TTL。
- **优雅离线**：连接关闭时校验当前 `sessionID` 是否一致后删除键，防止旧连接关闭误删新登录连接的键。

---

## 🛠️ 技术栈清单

| 类别 | 核心技术选型 | 说明 |
| :--- | :--- | :--- |
| **编程语言** | Go 1.25.0 | 高性能并发语言支持 |
| **微服务框架** | [go-zero](https://github.com/zeromicro/go-zero) v1.8.4 | 集成 RPC、API、缓存、服务治理的一体化框架 |
| **RPC & 序列化** | gRPC v1.83.0 / Protobuf v1.36.11 | 高效服务间通信与接口定义 |
| **长连接通信** | Gorilla WebSocket v1.5.3 | 高性能 WebSocket 网关核心 |
| **关系型数据库** | MySQL 8.4 | 用户中心、好友关系、群组架构（行缓存+事务） |
| **文档数据库** | MongoDB 8.0 (ReplicaSet) | 聊天消息存储（`chat_log`）、会话与已读游标模型 |
| **缓存与状态** | Redis 7.4 (go-redis/v9) | 行级数据缓存、用户在线状态、分布式幂等锁 |
| **消息队列** | Apache Kafka 3.9 (KRaft 模式) | 消息总线削峰、异步持久化、多网关广播扇出 |
| **服务发现与协调**| etcd v3.5 | 微服务注册与动态发现 |
| **动态配置中心** | Sail (HYY-yu/sail-client) | 集中式配置管理与动态拉取 |
| **API 网关** | Apache APISIX 3.17 | REST API 统一接入路由与流量治理 |
| **分布式链路追踪**| OpenTelemetry / Jaeger v2.20 | 全链路 Context 传递与调用拓扑追踪 |
| **度量与监控** | Prometheus v3.13 / Grafana v13.1 | 服务吞吐、时延、队列积压等指标可视化 |
| **日志分析体系** | ELK (Elasticsearch + Logstash + Kibana + Filebeat) | 结构化日志收集与检索 |

---

## 📂 代码结构全景目录

```text
ccg-chat/
├── apps/                               # 微服务业务模块
│   ├── user/                           # 用户中心服务
│   │   ├── api/                        # User REST API (端口: 10005)
│   │   │   ├── internal/               # API 内部逻辑 (config, handler, logic, svc, types)
│   │   │   ├── etc/dev/user.yaml       # API 本地配置文件
│   │   │   ├── user.api                # goctl API 契约定义
│   │   │   └── user.go                 # API 启动入口
│   │   ├── rpc/                        # User gRPC RPC (端口: 10006)
│   │   │   ├── internal/               # RPC 内部逻辑 (config, logic, server, svc)
│   │   │   ├── etc/dev/user.yaml       # RPC 本地配置文件
│   │   │   ├── user.proto              # Protobuf 接口契约
│   │   │   ├── userclient/             # 自动生成的 gRPC 客户端封装
│   │   │   └── user.go                 # RPC 启动入口
│   │   └── models/                     # MySQL Users 数据访问层 (sqlc.CachedConn)
│   │
│   ├── social/                         # 社交关系与群组服务
│   │   ├── api/                        # Social REST API (端口: 10003)
│   │   │   ├── internal/               # API 内部逻辑 (friend, group 处理器与业务)
│   │   │   ├── etc/dev/social.yaml     # API 本地配置文件
│   │   │   ├── social.api              # goctl API 契约定义
│   │   │   └── social.go               # API 启动入口
│   │   ├── rpc/                        # Social gRPC RPC (端口: 10004)
│   │   │   ├── internal/               # RPC 内部逻辑 (friend/group 各业务 logic)
│   │   │   ├── etc/dev/social.yaml     # RPC 本地配置文件
│   │   │   ├── social.proto            # Protobuf 接口契约
│   │   │   ├── socialclient/           # 自动生成的 gRPC 客户端封装
│   │   │   └── social.go               # RPC 启动入口
│   │   └── socialmodels/               # MySQL Friends/Groups 数据访问层
│   │
│   ├── im/                             # 消息与即时通讯核心服务
│   │   ├── api/                        # IM 历史记录与会话 REST API (端口: 10001)
│   │   │   ├── internal/               # API 内部逻辑 (chatlog, conversation)
│   │   │   ├── etc/dev/im.yaml         # API 本地配置文件
│   │   │   ├── im.api                  # goctl API 契约定义
│   │   │   └── im.go                   # API 启动入口
│   │   ├── rpc/                        # IM 会话管理 gRPC RPC (端口: 10002)
│   │   │   ├── internal/               # RPC 内部逻辑 (会话建立/已读详情 logic)
│   │   │   ├── etc/dev/im.yaml         # RPC 本地配置文件
│   │   │   ├── im.proto                # Protobuf 接口契约
│   │   │   ├── imclient/               # 自动生成的 gRPC 客户端封装
│   │   │   └── im.go                   # RPC 启动入口
│   │   ├── ws/                         # IM WebSocket 接入网关 (端口: 10090)
│   │   │   ├── websocket/              # WebSocket 核心引擎 (Conn, Server, Route, Frame)
│   │   │   ├── internal/gateway/       # 实时路由分发引擎 (Runtime, Kafka 消费者, 扇出)
│   │   │   ├── internal/handler/       # 消息路由绑定 (user.online, conversation.chat 等)
│   │   │   ├── internal/svc/           # 依赖注入上下文与限流器
│   │   │   ├── etc/dev/im.yaml         # WS 网关本地配置文件
│   │   │   └── im.go                   # WS 网关启动入口
│   │   └── immodels/                   # MongoDB 数据访问层 (MessageStore 接口与实现)
│   │       ├── message_store.go        # 消息持久化、序列分配、游标更新核心实现
│   │       ├── chatlogtypes.go         # 消息日志数据结构
│   │       └── conversationtypes.go    # 会话数据结构
│   │
│   └── task/                           # 异步任务与 MQ 消费者服务
│       └── mq/                         # Kafka 消费处理服务 (端口: 10091 metrics)
│           ├── internal/handler/       # 消费处理器 (chat command, read command)
│           │   ├── command/chat.go     # 聊天消息落库与投递事件生产
│           │   ├── command/read.go     # 已读游标推进处理
│           │   └── listen.go           # 消费者集群生命周期注册
│           ├── etc/dev/task.yaml       # MQ 消费者本地配置文件
│           └── task.go                 # 任务服务启动入口
│
├── pkg/                                # 通用公共基础库与组件封装
│   ├── configserver/                   # Sail 配置中心客户端 (本地配置兜底与启动快照)
│   ├── constants/                      # 全局常量定义 (Redis 键前缀、消息类型、群权限等)
│   ├── ctxdata/                        # JWT 令牌解析与 Context 用户信息提取 (GetUId)
│   ├── encrypt/                        # 密码哈希与加密算法工具 (Bcrypt)
│   ├── grpcx/                          # gRPC 错误码与业务错误 (xerr) 双向映射工具
│   ├── imcontract/                     # 跨服务消息与事件契约 (Command/Event JSON 结构)
│   ├── interceptor/                    # gRPC 拦截器 (访问日志、并发限制、分布式幂等)
│   ├── job/                            # 重试与退避策略工具
│   ├── kafkax/                         # 高可靠 Kafka 生产者与消费者封装 (支持 Tracing/DLQ)
│   ├── middleware/                     # HTTP 中间件 (令牌桶限流、分布式幂等拦截)
│   ├── online/                         # 基于 Redis 的单用户在线状态管理组件
│   ├── resultx/                        # 统一 HTTP JSON 响应包装器 ({code, msg, data})
│   ├── wuid/                           # 基于 MySQL 协调器的 64 位分布式唯一 ID 生成器
│   └── xerr/                           # 业务错误码与多语言错误信息定义
│
├── cmd/                                # 命令行工具与性能套件
│   └── bench/                          # 万人群聊高并发压测套件 (cmd/bench/main.go)
│
├── deploy/                             # 部署、脚本与数据库模式
│   ├── dockerfile/                     # 各微服务的构建 Dockerfile
│   ├── mk/                             # 模块化 Makefile 脚本
│   ├── mongo/                          # MongoDB 副本集初始化脚本 (entrypoint.sh, init.js)
│   ├── script/                         # 一键测试与构建脚本
│   └── sql/                            # 数据库建表 SQL (user.sql, social.sql, wuid.sql 等)
│
├── components/                         # 本地基础设施容器配置与数据挂载
│   ├── apisix/                         # APISIX 路由与配置文件
│   ├── elasticsearch/                  # Elasticsearch 数据与配置
│   ├── etcd/                           # etcd 数据目录
│   ├── kafka/                          # Kafka 本地数据与分区挂载
│   ├── mongo/                          # MongoDB 挂载数据
│   ├── mysql/                          # MySQL 配置文件与慢查询日志
│   ├── redis/                          # Redis 持久化数据
│   └── sail/                           # Sail 配置中心配置文件
│
├── docker-compose.yaml                 # 一键拉起 13 个基础依赖中间件
├── Makefile                            # 项目构建与发布自动化指令
├── start.cmd                           # Windows 本地多窗口一键服务启动脚本
└── go.mod                              # Go 模块依赖与版本管理
```

---

## 🔌 服务拓扑、端口与通信契约

### 1. 内部服务与端口映射

| 服务名称 | 进程类型 | 监听端口 | 协议 | 主要职责 |
| :--- | :--- | :--- | :--- | :--- |
| **APISIX Gateway** | 容器网关 | `9080` / `9443` | HTTP / HTTPS | 外部统一统一反向代理接入与路由 |
| **User API** | 微服务 | `10005` | HTTP (REST) | 用户注册、登录、信息获取、用户搜索 |
| **User RPC** | 微服务 | `10006` | gRPC | 用户凭据验证、用户信息批量检索、发号 |
| **Social API** | 微服务 | `10003` | HTTP (REST) | 好友申请/处理、建群、加群、成员列表 |
| **Social RPC** | 微服务 | `10004` | gRPC | 好友与群成员关系校验、群版本号查询 |
| **IM API** | 微服务 | `10001` | HTTP (REST) | 聊天历史拉取、消息已读统计、会话列表 |
| **IM RPC** | 微服务 | `10002` | gRPC | 创建单聊/群聊会话、已读详情检索 |
| **IM WS Gateway** | 微服务 | `10090` | WebSocket | 长连接鉴权、即时投递、在线心跳、群消息扇出 |
| **Task MQ** | 消费者 | `10091` | Metrics/内部 | 消费 Kafka 命令、MongoDB 原子落库、投递事件生产 |

---

### 2. Kafka 核心主题 (Topic)

| 主题名称 (Topic) | 默认分区数 | 生产者 (Producer) | 消费者 (Consumer) | 业务用途 |
| :--- | :---: | :--- | :--- | :--- |
| `im.chat.command.v1` | 16 | IM WS Gateway | Task MQ Service | 客户端上行的聊天消息命令流（Key: conversationId） |
| `im.read.command.v1` | 32 | IM WS Gateway | Task MQ Service | 客户端已读游标前进命令流 |
| `im.delivery.v1` | 16 | Task MQ Service | IM WS Gateway (各节点) | 消息落库完成后发起的实时投递广播流 |
| `social.group.membership.v1` | 16 | Social RPC | IM WS Gateway (各节点) | 群成员增删通知，驱动网关同步群版本与快照 |
| `*.dlq` | 16/32 | Kafkax 组件 | 运维审计系统 | 各主题对应的死信队列，保障极端异常数据不丢失 |

---

### 3. 数据库与存储模型

#### MySQL (核心表设计)
- **`users`**：用户基本信息（UID、手机号、密码哈希、头像等）。
- **`friends`**：好友关系双向存储，带 `(user_id, friend_uid)` 唯一索引。
- **`friend_requests`**：好友申请单及处理结果（未处理、通过、拒绝）。
- **`groups`**：群组元数据，包含 `member_version`（版本号，递增驱动快照更新）与 `member_count`。
- **`group_members`**：群成员与角色等级（创建者、管理员、普通成员）。
- **`group_requests`**：进群申请审批单。
- **`wuid`**：WUID 全局唯一发号器计数表。

#### MongoDB (核心集合设计)
- **`chat_log`**：聊天消息物理存储。索引：`{conversationId: 1, seq: 1}`（保序查询）、`{sendId: 1, clientMsgId: 1}`（幂等唯一）。
- **`conversation`**：会话元数据，维护会话级自增序号 `{currentSeq: NumberLong}` 及最新消息快照。
- **`user_conversations`**：用户维度的会话视图，记录用户已读位置 `{userId, conversationId, lastReadSeq, joinedSeq}`。

---

## 🚀 快速开始与本地运行

### 环境准备

确保本地已安装以下环境：
- **Go**: `1.25.0` 或更高版本
- **Docker** 与 **Docker Compose**
- **Git**

---

### 1. 启动基础设施中间件

在项目根目录下，通过 Docker Compose 一键启动所有必需的中间件（MySQL, MongoDB, Redis, Kafka, etcd, Jaeger 等）：

```powershell
docker-compose up -d
```

> **提示**：首次启动时，`kafka-init` 容器会自动创建所有预定义 Topic，MySQL 会自动执行 `deploy/sql` 中的建表脚本，MongoDB 会自动配置副本集 `rs0`。

---

### 2. 初始化数据库与索引

如需重新初始化或手动验证数据库索引：

- **MySQL 表结构**：已挂载 `deploy/sql/*.sql`。
- **MongoDB 索引**：进入 `deploy/mongo` 执行初始化或依赖各服务启动时的 `EnsureIndexes` 自动构建。

---

### 3. 启动所有微服务

#### 方式一：Windows 一键快速启动（推荐）

直接运行根目录的批处理脚本，将在独立命令行窗口中拉起 8 个核心子服务：

```powershell
.\start.cmd
```

#### 方式二：手动逐个启动

可分别在不同终端中按顺序启动以下服务：

```powershell
# 1. User 服务 (RPC & API)
go run apps/user/rpc/user.go -f apps/user/rpc/etc/dev/user.yaml
go run apps/user/api/user.go -f apps/user/api/etc/dev/user.yaml

# 2. Social 服务 (RPC & API)
go run apps/social/rpc/social.go -f apps/social/rpc/etc/dev/social.yaml
go run apps/social/api/social.go -f apps/social/api/etc/dev/social.yaml

# 3. IM 服务 (RPC & API & WebSocket Gateway)
go run apps/im/rpc/im.go -f apps/im/rpc/etc/dev/im.yaml
go run apps/im/api/im.go -f apps/im/api/etc/dev/im.yaml
go run apps/im/ws/im.go -f apps/im/ws/etc/dev/im.yaml

# 4. Task 异步消费服务
go run apps/task/mq/task.go -f apps/task/mq/etc/dev/task.yaml
```

---

## ⚡ 高并发压测验证

项目内置了针对万人超大群聊的专业压测套件（位于 `cmd/bench`），用于模拟成千上万并发连接并实时采集延迟分位数（P50/P90/P99）、保序性以及幂等性指标。

### 1. 快速冒烟测试 (50 连接)

```powershell
go run cmd/bench/main.go -smoke
```

### 2. 万人群聊全量验收压测 (10,000 连接)

```powershell
go run cmd/bench/main.go -connections=10000 -steady-rate=20 -steady-duration=10m -burst-rate=50 -burst-duration=2m
```

### 压测验收指标标准

- **Accepted 延迟（网关收包）**：P99 ≤ 100ms
- **Persisted 延迟（落库确认）**：P99 ≤ 500ms
- **Delivered 延迟（全员投递）**：P99 ≤ 1000ms
- **消息乱序数 (Disordered)**：0（零乱序）
- **重复投递数 (Duplicate)**：0（零重复）

---

## 📜 代码生成指令

修改 `.api`、`.proto` 或 SQL 文件后，请使用对应的 `goctl` 命令重新生成代码：

```powershell
# User 服务代码生成
goctl rpc protoc apps/user/rpc/user.proto --go_out=apps/user/rpc --go-grpc_out=apps/user/rpc --zrpc_out=apps/user/rpc
goctl api go -api apps/user/api/user.api -dir apps/user/api -style gozero
goctl model mysql ddl -src=deploy/sql/user.sql -dir=apps/user/models -c

# Social 服务代码生成
goctl rpc protoc apps/social/rpc/social.proto --go_out=apps/social/rpc --go-grpc_out=apps/social/rpc --zrpc_out=apps/social/rpc
goctl api go -api apps/social/api/social.api -dir apps/social/api -style gozero
goctl model mysql ddl -src=deploy/sql/social.sql -dir=apps/social/socialmodels -c

# IM 服务代码生成
goctl rpc protoc apps/im/rpc/im.proto --go_out=apps/im/rpc --go-grpc_out=apps/im/rpc --zrpc_out=apps/im/rpc
goctl api go -api apps/im/api/im.api -dir apps/im/api -style gozero
```

---

<div align="center">
Made with ❤️ by FlameCCG Team
</div>
