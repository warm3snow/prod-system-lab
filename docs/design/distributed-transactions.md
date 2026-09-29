# 分布式事务：现在实际用什么（主流方案与对比）

> 本文聚焦一个问题：**现在（尤其互联网系统）实际在用的分布式事务方案有哪些？**
> 只展开四类最主流、最活跃的方案：**本地消息表 / Outbox、事务消息、Saga、最大努力通知 + 对账**。
> 应用层 2PC、数据库内部 2PC、TCC 的机制不在本文展开（定位见 §1）。
> 文中数字均来自本项目实验实测（`docs/experiments/`），未测项不宣称。

## 1. 开头对比

### 1.1 先纠正三个流行误解

| 常见说法 | 实际情况 |
|---|---|
| "分布式事务现在基本不用了" | 不用的是**应用层同步 2PC**（锁窗口、可用性耦合、异构资源不支持）；最终一致方案（Outbox / 事务消息 / Saga）恰恰因微服务普及而成为标准配置 |
| "分布式事务 = 2PC" | 2PC 只是"强一致路线"里的一种实现；现在的主流解法**全部在最终一致路线**上 |
| "系统上了 MQ，双写问题就解决了" | MQ 不提供与 DB 的共同提交点；"订单已提交、事件未发布"的缺口要用 Outbox 或事务消息来补 |

> 背景一句（不展开）：应用层 2PC / XA 已退出互联网默认选型；TCC 属于金融强一致专项。
> 两者机制本文不介绍。

### 1.2 四类主流方案对比（本文主角）

| 方案 | 一致性延迟 | 主要应用场景 | 主要代价 | 代表实现 | 本项目 |
|---|---|---|---|---|---|
| **本地消息表 / Outbox** | 秒级（下界 = 投递机制） | 下单成功 → 履约 / 积分 / 通知事件；支付成功 → 入账与通知；注册成功 → 开通与关怀任务——任何"DB 提交后必须可靠发事件"的场景 | 投递延迟、积压治理、消费幂等 | 自建 Relay、Debezium CDC、Dapr、Spring Modulith | ✅ 已实现（EXP-09/10） |
| **事务消息** | 秒级 | 超时未支付自动关单（延迟消息）；支付成功 → 触发履约；派单 / 物流状态推送——RocketMQ 生态内的"DB 提交后必发消息" | 绑定 MQ；回查接口必须准确 | RocketMQ 半消息 + 回查 | —（Kafka 无此能力） |
| **Saga** | 秒级 ～ 分钟级 | 旅行预订（机票 + 酒店 + 支付组合下单）；电商履约（订单 → 库存 → 支付 → 发货）；跨系统开户 / 投保等长流程 | 无隔离性；每一步都要写补偿 | Temporal、流程编排引擎、自研状态机 | 选做边界 |
| **最大努力通知 + 对账** | 分钟 ～ 小时级 | 支付结果回调商户；渠道 T+1 对账与差错处理；积分 / 卡券同步第三方 | 时效不宜承诺；必须有对账 | 支付回调 + 对账平台 | 选做 |

### 1.3 方案导航图

```mermaid
flowchart TB
    NEED["跨资源一致性需求<br/>（改动要跨库 / 跨服务 / 跨 DB-MQ）"]
    NEED --> Q1{"能合并进单库吗？"}
    Q1 -->|"能"| LOCAL["本地事务<br/>—— 首选：从根上消灭分布式事务"]
    Q1 -->|"不能"| Q2{"不一致的形态？"}
    Q2 -->|"DB ↔ MQ 双写"| P1["Outbox / 事务消息"]
    Q2 -->|"跨服务长流程"| P2["Saga 补偿链"]
    Q2 -->|"对外通知 / 时效不敏感"| P3["最大努力通知 + 对账"]
    P1 --> BASE["共同底座：幂等 + 有界 + 对账"]
    P2 --> BASE
    P3 --> BASE
```

## 2. 最常见的四类方案

### 2.1 本地消息表 / Outbox —— 最普遍

```mermaid
sequenceDiagram
    autonumber
    participant APP as 业务服务
    participant DB as MySQL（事件真相）
    participant RL as Relay 投递器
    participant MQ as Kafka
    participant CS as Consumer

    APP->>DB: ① 同一本地事务：业务数据 + Outbox(PENDING)
    Note over APP,DB: 业务提交 == 事件提交<br/>不存在「业务在、事件丢」
    RL->>DB: ② 轮询 PENDING（或 CDC 订阅 binlog）
    RL->>MQ: ③ 投递（at-least-once）
    MQ-->>RL: 确认
    RL->>DB: ④ 仅在确认后标记 SENT
    MQ->>CS: ⑤ 投递（允许重复）
    CS->>DB: ⑥ 同一事务：Inbox 去重 + 副作用
    Note over CS,DB: 重复被唯一键吸收；位点最后提交<br/>（不越过未完成消息）
```

**原理三步**：

1. 业务数据与事件**同一个本地事务**写入 Outbox 表（PENDING）——"业务提交 == 事件提交"；
2. 独立投递器把事件投递到 MQ（at-least-once），**仅在 MQ 确认后**标记 SENT，确认前崩溃 = 合法重发；
3. 消费端用 Inbox 去重（**去重与副作用同一事务**），位点最后提交——重复投递被唯一键吸收，副作用恰好一次。

**两种投递实现**：

| 实现 | 延迟 | 特点 |
|---|---|---|
| 轮询发布（应用内 Relay） | 下界 = 轮询间隔（本项目 500ms） | 实现最简、不依赖额外组件；对 DB 有轮询与标记负载（需批量优化） |
| CDC 拖尾（Debezium 等） | binlog 级（毫秒 ～ 几十毫秒） | 应用侧无投递代码；引入 Kafka Connect 运维面 |

**CDC 投递流程图**（以 Debezium + Kafka Connect 为例）：

```mermaid
flowchart LR
    subgraph APP["业务服务（无 Relay 代码）"]
        TX["同一本地事务：<br/>业务数据 + Outbox(INSERT)"]
    end

    subgraph DBS["MySQL"]
        BIN["binlog 变更流"]
    end

    subgraph CONN["CDC 连接器（Kafka Connect + Debezium）"]
        ROUTER["Outbox Event Router<br/>识别 outbox INSERT，<br/>行变更 → 事件消息"]
    end

    KF["Kafka"]
    CS["Consumer<br/>Inbox 去重 + 副作用"]

    TX -->|"① 提交"| BIN
    BIN -->|"② 订阅"| ROUTER
    ROUTER -->|"③ 投递"| KF
    KF -->|"④ 消费"| CS
```

CDC 与轮询的关键差异：**应用侧没有投递代码**——不轮询、不回写 `SENT` 标记；投递进度
记录在 Kafka Connect 的 offset 里；Outbox 表的清理不再依赖状态机，改由 TTL / 归档任务
负责。消费端语义完全不变（Inbox 去重 + 副作用同事务）。

**代价与治理**：投递延迟必须被业务接受；积压要有指标、水位与反压；消费必须幂等；坏消息要显式失败（DEAD）并可重放。

**本项目实测锚点**（EXP-09/10/17）：投递延迟 P99 1.97s；Kafka 停服 90s 期间下单 **48000 单 0 失败**（写路径不依赖 MQ）；Kafka 数据丢失事故中 5208 条事件靠 Outbox 重放修复；orders : outbox : inbox : notifications 四表 1:1:1 对账。

### 2.2 事务消息 —— Outbox 思想的 MQ 内建版

```mermaid
sequenceDiagram
    autonumber
    participant P as Producer（业务服务）
    participant B as MQ（如 RocketMQ）
    participant C as Consumer

    P->>B: ① 发送半消息（已落存储，消费者不可见）
    P->>P: ② 执行本地事务（写业务库）
    alt 本地事务成功
        P->>B: ③ Commit 半消息
        B->>C: 投递（消费者可见）
    else 本地事务失败
        P->>B: ③ Rollback 半消息
        Note over B: 消息丢弃，不投递
    end
    Note over P,B: 若 ② 之后进程崩溃、结果未知：<br/>Broker 定时回查 ④ 生产者本地事务状态，<br/>按回查结果决定 Commit / Rollback
```

**原理**：半消息（prepare，对消费者不可见）→ 执行本地事务 → 按结果 Commit / Rollback → 结果未知时 Broker **定时回查**本地事务状态。

**与 Outbox 的关系**：思想同源——都是"先落地、后确认、可查询"。区别是把"事件表 + 自建 Relay"换成了"MQ 内建半消息 + 回查"，不用自己写投递器。

**代价**：绑定 MQ 能力（Kafka 无此特性）；回查接口必须能准确回答"本地事务成功与否"（等价于本地事务状态必须可查询）；消费端的外部修改依旧靠幂等兜底。

### 2.3 Saga —— 跨服务长流程

```mermaid
flowchart LR
    T1["T1 创建订单"] --> T2["T2 扣库存"] --> T3["T3 扣款"] --> T4["T4 履约"]
    T4 -.->|"失败 → 逆序补偿"| C3["C3 退款"] -.-> C2["C2 释放库存"] -.-> C1["C1 取消订单"]
    T3 -.->|"失败"| C2
    T2 -.->|"失败"| C1
```

**原理**：把长流程拆成一串本地事务 T1..Tn，每步配一个补偿操作；某步失败，**逆序执行已完成步骤的补偿**。

**两种实现形态**：编排（orchestration，中心状态机 / 流程引擎驱动，如 Temporal）与协同（choreography，服务间靠事件互相触发）。

**适用**：跨服务、步骤多、时长长——旅行预订（机票 → 酒店 → 支付）、电商履约（订单 → 库存 → 支付 → 发货）。

**代价**：

- **无隔离性**：中间态对外可见（"库存已扣、支付未完成"），需要业务容忍，或用状态机/语义锁控制；
- **补偿 ≠ 回滚**：补偿是对**已提交**操作的业务语义反向操作（退款不等于"没扣过款"），可能失败，需要重试 + 人工兜底。

### 2.4 最大努力通知 + 对账 —— 兜底形态

```mermaid
flowchart TB
    EV["事件发生（如支付成功）"] --> N["尽力通知对端<br/>（HTTP 回调 / 消息）"]
    N --> Q{"对端确认成功？"}
    Q -->|"是"| DONE["完成"]
    Q -->|"否"| R["有限重试<br/>（间隔递增、次数上限）"]
    R --> Q
    R -.->|"重试用尽"| REC["进入对账清单"]
    REC --> ALIGN["定时对账：比对双方流水<br/>差异 → 自动补发 / 人工修正"]
```

**原理**：事件发生 → 尽力通知对端 → 按策略有限重试 → **不承诺必达**；定时对账比对双方数据，差异进入修正流程。案例：支付结果回调、物流状态分发。

**代价**：时效不宜承诺；"没有对账的最大努力通知 = 听天由命"。很多公司的"分布式事务"最后一环就是对账系统。

## 3. 共同底座（选哪个都绕不开）

| 纪律 | 一句话 | 本项目落点 |
|---|---|---|
| 幂等 | 超时、重复、重放是常态，每个参与方的每个操作都要幂等 | 幂等占位键（EXP-03）、Inbox 去重键（EXP-09） |
| 有界 | 重试次数、积压水位、时间预算全部设上限，超限**明确拒绝**而非排队 | 重试 ≤3 次、反压水位 200000（EXP-10） |
| 对账 | 所有方案都有边界，不一致必须能被"发现" | 守恒 + 1:1:1 + 客户端账本（EXP-03/09/18） |

## 4. 参考资料

1. [microservices.io：Transactional Outbox Pattern](https://microservices.io/patterns/data/transactional-outbox.html)
   — Outbox 模式的标准定义（含轮询与 CDC 两种投递实现）。
2. [Debezium：Outbox Event Router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)
   — CDC 实现 Outbox 的产品化参考。
3. [Apache RocketMQ：事务消息](https://rocketmq.apache.org/docs/featureBehavior/04transactionmessage/)
   — 半消息 + 回查机制的官方文档。
4. [Apache Kafka：Message Delivery Semantics](https://kafka.apache.org/41/design/design/#message-delivery-semantics)
   — Kafka 事务与外部系统协调的边界："Kafka 事务不覆盖外部 MySQL 修改"。
5. [Sagas（Garcia-Molina & Salem, 1987）](https://www.cs.cornell.edu/andru/cs711/2002fa/reading/sagas.pdf)
   — Saga 补偿链的原始论文。
6. 项目内部：`docs/experiments/EXP-09.md`（Outbox/Inbox 与崩溃点测试）、`EXP-10.md`
   （积压、反压与消费并行）、`EXP-17.md`（事件链路 HA）、`EXP-18.md`（恢复与跨组件对账）、
   `docs/design/architecture.md`（ADR-018/019 与实测基线）。
