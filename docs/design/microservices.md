# 微服务架构最佳实践（主流落地方式与参考架构）

> 本文回答一个问题：**主流（尤其互联网系统）微服务架构现在实际怎么落地？**
> 覆盖拆分、通信、数据、弹性、网关治理、发布、可观测性、安全与组织九条实践，每条给出
> 主流做法、常见反模式，以及与本项目已有实测结论的映射；另附服务网格能力边界（§4.5.1）
> 与注册/配置中心的三档对接方式及 Go 框架选型（§5）。
>
> **定位**：本项目主线是**模块化单体**（roadmap §1.1，微服务属选做）；本文是**对照学习与演进
> 参考**，不改变课程范围。文中引用数字均来自本项目实测（`docs/experiments/`），未测项不宣称。
> 跨服务一致性方案的机制与对比见 `distributed-transactions.md`，本文不重复展开。

## 1. 开头先纠正三个误解

| 常见说法 | 实际情况 |
|---|---|
| "微服务比单体先进，单体是技术债" | 微服务是**组织与部署的边界工具**，收益（独立部署 / 独立伸缩 / 故障隔离 / 团队自治）必须用分布式系统税换取：网络不可靠、最终一致、运维面 N 倍、跨进程调试 |
| "拆得越细越微服务" | 一次请求跨 6 个服务时尾延迟相乘、故障叠加；且容易出现**分布式单体**——独立部署但必须一起发布，比模块化单体更难维护 |
| "上了 Service Mesh / 注册中心就有了微服务能力" | 这些只解决网络层横切（mTLS / 重试 / 遥测）；拆错边界、共享数据库、无幂等重试，一个都治不了 |

**判据一句话**：单体的痛（发布排队、无法独立扩容、故障无法隔离）真实发生时，才用微服务换；
否则先把单体**模块化**（本项目做法：一个进程内清晰模块边界 + 一本预算账）。

## 2. 什么时候拆、什么时候不拆

| 信号 | 建议 |
|---|---|
| 多团队排队发布同一单体，互相阻塞 | 拆分收益开始成立（康威定律：架构边界 ≈ 团队边界） |
| 模块伸缩特性差异大（读多写少 vs CPU 密集） | 按模块独立扩缩容 |
| 非核心模块故障不得影响核心交易 | 跨进程隔离（同进程隔离本项目已验证：EXP-12） |
| 领域边界清晰（DDD 限界上下文、数据所有权明确） | 可拆——**数据所有权是边界的试金石**：一张表被两个服务写，边界就是假的 |
| 团队小、领域不清、流量不高 | **不拆**，模块化单体即可（本项目主线） |

演进路径（Strangler Fig，不要一次重写）：

```mermaid
flowchart LR
    M["单体<br/>一个进程 · 一个库"] --> MM["模块化单体<br/>进程内清晰模块边界<br/>本项目：internal/api · store · relay · consumer"]
    MM -->|"按限界上下文逐个抽取"| MS["微服务<br/>独立部署 · 独立数据"]
    M -.->|"跳过模块化直接大拆<br/>最常见的翻车路径"| X["分布式单体"]
```

## 3. 主流参考架构（总图）

### 3.1 架构图

```mermaid
flowchart TB
    CL["客户端：Web / 移动端 / 第三方"]
    CDN["CDN / WAF"]

    subgraph EDGE["接入层"]
        GW["API 网关<br/>认证 · 限流 · 路由 · 灰度"]
        BFF["BFF（按端聚合，可选）"]
    end

    subgraph SVC["服务层（独立部署 · 独立数据所有权）"]
        OS["订单服务"] --- ODB[("订单库")]
        IS["库存服务"] --- IDB[("库存库")]
        PS["支付服务"] --- PDB[("支付库")]
        NS["通知服务"] --- NDB[("通知库")]
    end

    BUS["事件总线（Kafka）<br/>Outbox 投递 · 幂等消费"]

    subgraph PLAT["平台层"]
        MESH["服务网格控制面<br/>mTLS · 流量治理"]
        REG["注册 / 配置中心"]
        CI["CI/CD · GitOps"]
    end

    OBS["可观测性：指标 + 日志 + 链路追踪 + SLO 告警"]

    CL --> CDN --> GW --> BFF
    BFF --> OS & IS
    OS -->|"同步：gRPC / REST"| IS
    OS -->|"异步事件"| BUS
    BUS --> NS & IS
    PS -.-> BUS
    PLAT -.-> SVC
    OBS -.-> SVC
```

### 3.2 各层职责与常见错误

| 层 | 职责 | 主流实现 | 常见错误 |
|---|---|---|---|
| 接入层 | 认证、限流、路由、灰度、协议转换 | Nginx/Envoy、Kong、APISIX、云网关；BFF 按端聚合 | 业务逻辑堆进网关；网关无 owner 变巨石 |
| 服务层 | 业务能力，独立部署与独立数据 | Go/Java 服务、gRPC/REST | 同步调用链过深；共享数据库 |
| 事件层 | 服务间解耦、最终一致 | Kafka / RocketMQ + Outbox / 事务消息 | 以为"上了 MQ"双写缺口自动消失（见 `distributed-transactions.md`） |
| 平台层 | 治理与交付基础设施 | Mesh、注册/配置中心、CI/CD、Secret 管理 | 过早引入 Mesh；平台无产品负责人 |
| 可观测性 | 定位、告警、容量 | Prometheus/Grafana、OTel、Jaeger | 只有指标无链路；告警靠人肉巡检 |

## 4. 九条最佳实践

### 4.1 拆分：围绕业务能力，数据所有权随服务

- 每服务**独占自己的库/表**，跨服务只能 API 或事件，禁止读写别人的表；
- 好边界特征：高内聚、低耦合、可独立部署、可独立回滚；
- 坏边界特征：按技术分层拆（dao / service / web 各一个"服务"）、按人随意拆、共享表。

### 4.2 通信：能异步就异步，同步链路必须设上限

```mermaid
flowchart TB
    subgraph SYNC["同步链（RPC）：暂时耦合"]
        S1["订单"] --> S2["库存"] --> S3["支付"] --> S4["履约"]
        S4 -.->|"任一环慢/挂 → 全链受累、尾延迟相乘"| S1
    end
    subgraph ASYNC["异步（事件）：空间解耦 + 最终一致"]
        A1["订单"] -->|"发布 OrderCreated"| AB["事件总线"]
        AB --> A2["库存消费"]
        AB --> A3["通知消费"]
        AB --> A4["审计消费"]
    end
```

- 选型：查询/强交互用 REST/gRPC；状态变更通知与跨服务流程用事件；
- 纪律：同步链深度 ≤3；**每条跨进程调用必须有超时预算**——本项目 EXP-11 实测：无预算时
  30s 本地锁故障被放大成全链路抖动，有 1s 总预算后同一故障变为"写 504 明确分类 + 读基本
  无损"（该结论跨进程同样成立，且只会更重要）；
- 契约先行：Protobuf/OpenAPI + 兼容性检查 + 消费者驱动契约测试（Pact）；破坏性变更走
  expand/contract。

### 4.3 数据：Database per Service，跨服务一致性用最终一致方案

- 禁止共享数据库——它把"服务边界"变回"单体边界"，还叠加了网络故障面；
- 跨服务写操作：Saga / Outbox / 事务消息 / 对账（四类主流方案与代价详见
  `distributed-transactions.md`）；
- 共同底座不变：**幂等 + 有界 + 对账**；
- CQRS 只在读写模型差异大时引入（如复杂列表页），不是默认配置。

### 4.4 弹性：超时 → 重试 → 熔断 → 隔离 → 降级，五件套

```mermaid
flowchart LR
    R["跨进程调用"] --> T["① 超时<br/>总时间预算贯穿"]
    T --> RT["② 重试<br/>仅幂等 · 退避+抖动 · 次数上限"]
    RT --> CB["③ 熔断<br/>连续失败 open → half-open 探测"]
    CB --> BH["④ 隔离<br/>按依赖分账资源池，禁止共享"]
    BH --> FB["⑤ 降级<br/>显式可观测的降级结果"]
```

本项目实测（EXP-11/12）给出的四条硬结论，微服务语境全部适用：

| 结论 | 实测证据 |
|---|---|
| 重试必须受总预算约束，否则乘法放大 | 无准入 3000 rps：失败 96%、重试放大 1.19×；有准入：干净 429、放大 1.001× |
| **慢比失败更危险** | 慢依赖 2s 无隔离时占满 200 在途槽位 60s，核心读通过率仅 16% |
| 隔离必须按依赖分账 | 隔离后模拟器仅收到 14 次调用，核心路径与基线无差别 |
| 核心校验不可熔断/降级 | 库存与幂等约束永远不允许"假成功" |

### 4.5 网关与治理：入口统一、治理分层、按需引入

- 网关只做横切：认证、限流、路由、灰度、可观测——业务逻辑不进网关；
- 服务网格（mTLS、流量切分、遥测下沉）在**服务规模 ~10+、多语言栈、合规要求 mTLS** 时
  引入；引入后 Mesh 层重试与业务层重试必须共用同一预算，否则是新的乘法放大源；
- 服务发现优先用平台内建（K8s Service/DNS），不要重复造注册中心；注册与配置中心的三档
  对接方式（SDK / Sidecar / 平台原生）与 Go 框架选型见 §5。

#### 4.5.1 服务网格能力边界：哪些能"配置化"，哪些仍必须开发

> 常见预期是"上了 Istio，重试/超时/熔断/隔离/限流就都不用写了"。实际能搬走的是**网络传输
> 横切**这一半；业务语义层一样都省不掉，且网格重试是**放大器**——应用没有幂等兜底，网格只会
> 更快地制造重复请求。

| 能力 | 网格能做到（配置化） | 仍必须应用层开发 | 本项目实测依据 |
|---|---|---|---|
| 重试 | route 级 retry（attempts / perTryTimeout / retryOn），可按路由差异化 | ① 幂等保证——网格只懂 HTTP，不懂"这是同一笔业务"；② 统一预算——网格 × 客户端 × 应用三层重试必须并账 | EXP-11：重试放大 1.19×（无约束）vs 1.001×（有预算） |
| 超时 | 单跳 route timeout；Envoy 有 deadline 传递头机制，但需显式配置且非全协议通用 | **端到端总截止时间**——网格超时是"每跳"的，逐跳相乘即超预算；ctx 取消无用工作（网格只能停止等待，不能让 goroutine 停下） | EXP-11：1s 总预算把 30s 锁故障变为"写 504 分类 + 读无损" |
| 准入 / 限流 | 本地限流、连接池上限（maxConnections / maxPendingRequests / maxRequests）近似在途上限 | 业务分类拒绝（429/503/504 口径）、探针豁免、按路径差异化；全局限流需外部服务（local 限流按副本计，总预算 = N × 本地，与令牌桶同一本账） | EXP-11/13：过载 50% 干净 429；预算随副本数放大 |
| 熔断 | Envoy outlier detection 按 5xx/连接失败摘除实例；连接池级熔断 | 业务错误分类（409 业务拒绝、429 保护性拒绝不是故障信号）；half-open 探测语义；核心依赖不可熔断 | EXP-12：连续失败 5 次 open → half-open 探测并发 1 |
| 隔离 | 按目标主机的连接池限额 | 进程内按依赖分账的并发池 + 有界等待；**慢依赖保护**（比失败更危险，连接池限额挡不住应用侧 goroutine 堆积） | EXP-12：慢依赖 2s 无隔离占满 200 在途槽位 60s，核心读通过率仅 16% |
| 降级 | 静态 canned response / fault injection（演练利器） | 有业务语义的降级：stale 旧值、degraded 标记、字段省略；核心校验禁止降级 | EXP-08/12：stale 五态；降级可观测 |
| 发布与回滚 | **最强项**：权重路由、金丝雀、镜像流量、mTLS，零代码 | 门禁判定标准（业务 SLO 指标）；镜像回滚 ≠ 数据库回滚（expand/contract）；渐进式需 Flagger / Argo Rollouts + 业务分析指标 | EXP-15：坏版本 85s 识别、回滚 14s；DROP COLUMN → 1054 |
| 幂等 | **做不到**（网格重试反而放大对它的需求） | 幂等键 + 唯一约束 insert-first；消费端 Inbox 去重 | EXP-03、EXP-09 |
| 一致性 / 对账 | **做不到** | Outbox/Inbox、Saga、守恒 + 对账 | EXP-09/16/18 |

**为什么"不用开发"是幻觉**：

1. **层次错位**：网格工作在 L4–L7，凡需要"业务含义"的判断（什么算重复、什么算失败、什么值
   可降级）它都不懂——能重试，不能替你幂等；能返回 503，不能返回带 degraded 标记的业务数据；
2. **新耦合、新预算**：网格重试/超时必须与客户端、应用重试共用同一预算；超时顺序纪律：
   客户端预算 > 网格 route timeout > 服务端 deadline。不做这件事，网格让系统**更**不稳；
3. **成本是转移不是消失**：控制面运维、每 Pod sidecar 的资源与一跳延迟、xDS 配置复杂度、
   "这个 503 是应用返回的还是 sidecar 合成的"排障成本——分散在 N 个服务的少量代码，
   变成平台团队维护的一整套配置 + 全员都要理解它。

**上网格的最小纪律**：

1. 只对幂等/安全路由开重试；带副作用的 POST 默认不开（或要求幂等键存在）；
2. `attempts × perTryTimeout ≤ 客户端总预算`；三层重试收敛到只剩必要层；
3. 应用必须自持 deadline + ctx 取消——网格超时不可替代；
4. 应用的 5xx 要语义化（overload / timeout / dependency），否则 outlier detection 会误摘实例；
5. 保护性拒绝（429、backlog_limited 503）是否允许网格摘除，显式决定并写入文档；
6. 上网格前置条件：应用已幂等、错误已分类、已有总预算（EXP-03/11/12 即这套前置能力）。

一句话：**网格把"传输层治理"从 N 个服务收敛到 1 个平台，但没有把"业务语义正确性"搬走；
幂等和预算做不好时，网格是放大器，不是替代品。**

### 4.6 部署与发布：独立交付 + 渐进式 + 兼容性

- 每服务独立 pipeline、独立版本；容器 + K8s 为标准底座；
- Schema 演进只做 expand/contract：先扩列、双写/双读、后收缩——**镜像回滚 ≠ 数据库
  回滚**（EXP-15 实测：DROP COLUMN 后新版本立即 1054）；
- 渐进式交付：canary / blue-green + 自动门禁（EXP-15 实测：坏版本 ~85s 被识别，回滚
  14s，0 脏数据）；
- 变更原子化：一次发布一个 revision，否则回滚只退一步（EXP-15 陷阱）。

### 4.7 可观测性：三支柱关联 + SLO 症状告警

| 支柱 | 关键要求 | 本项目对应 |
|---|---|---|
| 指标 | 每服务 RED（rate/error/duration）+ 资源 + 队列水位；口径按 route 归一化 | Prometheus/Grafana，metrics 独立端口 2112 |
| 日志 | 结构化 + 关联 ID 贯穿全链路 | request_id 贯穿 HTTP → Outbox → Kafka header → Consumer（EXP-09） |
| 追踪 | OTel 上下文跨服务透传，一次请求一个 trace | traceparent 预留（本项目单进程，未展开多服务） |
| 告警 | 按症状（错误率/P99/队列）而非每项指标设阈值 | 告警"触发-送达-恢复"全链路已验证（EXP-19 Game Day） |

微服务把单进程调用栈拆成 N 个进程，**没有关联 ID 与 trace 的微服务等于不可调试**——
这是拆分前必须先建好的能力。

### 4.8 安全：零信任与最小权限

- 服务间 mTLS（网格或服务框架）+ 服务级身份，不信任网络位置；
- 用户认证统一到网关/OIDC（JWT），服务内只做授权校验；
- 每服务独立数据库账号，最小权限；密钥集中管理、可轮换、不入仓库（本项目约定：
  不提交明文密钥，不公开数据库、指标管理面和 `pprof`）。

### 4.9 组织：康威定律是架构的一部分

- 服务边界 ≈ 团队边界；一个服务一个 owner，**You build it, you run it**；
- 平台团队以产品方式提供 golden path（CI/CD、模板、可观测性基线），避免每个业务团队
  重复造轮子；
- 拆分顺序：先有 owner 与运维能力，再拆代码——反过来必然出现"没人负责的服务"。

## 5. 注册与配置中心：三档对接方式（侵入性对照）

> 架构图（§3）中的"注册 / 配置中心"**不是必然存在的独立组件**——它的职责可被下面三层中的
> 任一层吸收；且**注册与配置可以分别选路线**（如"K8s 发现 + Nacos 配置"是常见组合）。

### 5.1 三档对接模式

| 模式 | 服务发现（注册）怎么做 | 配置怎么做 | 侵入点 | 代表实现 |
|---|---|---|---|---|
| ① SDK / 框架内嵌（**有侵入**） | 进程内 SDK：注册 + 心跳/租约 + watch 对端列表（实例变更实时推送） | SDK watch / 长轮询 + 回调热更新（秒级生效） | **代码依赖 SDK 或框架装配** | go-zero（etcd/nacos/consul）、Kratos contrib、nacos-sdk-go、etcd clientv3、Consul API |
| ② Sidecar / Agent（**无代码侵入，有部署侵入**） | 边车代注册（registrator、Polaris Sidecar） | Agent 渲染配置文件 + 热加载信号 | 部署面多一个进程要运维 | Consul Template、Vault Agent、Polaris Sidecar、Istio（注册源 = K8s） |
| ③ 平台原生（**零侵入**） | K8s：readiness → EndpointSlice → kube-proxy/IPVS + CoreDNS | ConfigMap/Secret → env / 挂载文件 | 无 | K8s Service/DNS、Service Mesh |

选型前先看这几条关键差异：

- **实时性与元数据**：SDK 最快且可携带权重 / 版本 / 区域元数据（灰度路由的基础）；K8s 原生
  是 L4、无权重（灰度要靠 Gateway API 权重、多 Service 拆分或 Mesh 变通）；
- **负载均衡陷阱**：gRPC 长连接在 ClusterIP 后会"粘"在单个 Pod（默认 pick_first）——需要
  headless Service + 客户端 round_robin（`dns:///` resolver），或交给 Mesh；
- **优雅下线窗口**：SDK 靠显式注销 + 等待；K8s 靠 preStop + 摘流，端点传播有竞态窗口
  （本项目 EXP-14 实测 ~2s）；两者都不能消除窗口，最终由客户端幂等重试吸收；
- **配置更新的三种落地**：SDK watch 热更新（进程内生效）；挂载文件更新（kubelet 周期同步，
  应用必须自己 watch 文件）；env 注入**不会更新**——只能靠 reloader 重启或 checksum 注解
  触发滚动发布。

**本项目实例（③ 平台原生）**：组件发现全部走 K8s Service/DNS（`DB_DSN` = Service 名，
ADR-033；Kafka headless + `publishNotReadyAddresses`，ADR-036）；配置 = env/ConfigMap 冻结值，
重新发布生效。代价明确：无权重路由、配置变更 = 新 revision。

### 5.2 选型判定

| 条件 | 建议 |
|---|---|
| 全在 K8s 内、服务数 <10、能接受 L4 与重启式配置更新 | ③ 平台原生，不引入注册中心（少一个组件少一本运维账） |
| 需要权重/元数据路由、K8s 与 VM 混合部署、配置要求秒级热更新 | ① SDK 路线（Nacos/etcd/Consul + 框架） |
| 多语言栈、要求统一 mTLS/治理、不想改代码 | ② Mesh / Sidecar（Polaris、Istio、Consul） |
| 传统企业、Java 生态为主（Spring Cloud / Dubbo） | ① Nacos/Apollo（SDK）+ K8s 混合 |

### 5.3 Go 框架选型（服务发现与配置集成对照）

| 框架 | 定位 | 服务发现 | 配置中心 | 侵入性 |
|---|---|---|---|---|
| go-zero | 全家桶 + 代码生成，落地最快 | etcd（默认），nacos/consul 可接 | 内建 configcenter（etcd/nacos）支持热更新；也常用 yaml + env | 框架工作流侵入（goctl 生成骨架），业务代码基本透明 |
| Kratos | 云原生风格，组件可插拔 | etcd/consul/nacos/polaris，registry 为接口 | config 为接口，file/etcd/nacos/apollo/consul 均有 contrib，天然支持 watch | 中等：按接口组装，长期可控 |
| Kitex | 高性能 RPC | etcd/nacos/polaris 等 | 自理（HTTP 侧配 Hertz） | RPC 层侵入 |
| GoFrame | 企业级全家桶（类 Spring） | etcd/nacos/consul/polaris 内建 | 内建 | 框架侵入较强 |
| dubbo-go | 对齐 Dubbo 生态 | nacos/zookeeper/etcd | 有 | 框架侵入，适合与 Java 互操作 |
| 裸组合（Gin + grpc-go + OTel） | 自组装 | K8s DNS/headless 或官方 SDK | ConfigMap + reloader | 零框架侵入，治理自己写 |

**"go-zero 是不是最好"**：不是唯一答案，取决于判据——

- 要"最快把 Go 服务做成一套微服务"（代码生成、内建熔断/限流/降载/缓存、中文文档全）：
  go-zero 是很好的默认选择，尤其适合单体拆分第一站；
- 重视协议标准（gRPC/Protobuf 原生）与组件可替换、不想被工作流绑死：Kratos 往往更合适；
- 性能敏感、已有平台体系：Kitex；与 Java Dubbo 共存：dubbo-go；
- 走平台原生 / Mesh 路线时，框架的 registry 能力根本用不上——选型只关乎 RPC、治理库与
  开发体验。

**纪律兜底（EXP-11/12 结论，与框架无关）**：框架不会替你免除预算纪律——框架自带重试 +
客户端重试 + Mesh 重试必须共用同一时间预算（否则乘法放大）；慢依赖必须隔离；核心校验
不可降级；框架内建熔断只是"五件套"里的第 ③ 件，超时预算（①）与幂等（②）仍要自己设计。

## 6. 反模式清单

| 反模式 | 症状 | 修正 |
|---|---|---|
| 分布式单体 | 服务必须一起发布；一个改动跨 5 个仓库 | 重画边界，或合并回模块化单体 |
| 共享数据库 | 两服务写同一批表；schema 变更互相阻断 | 数据所有权收敛，跨服务走 API/事件 |
| 同步调用链 | 一次请求跨 6 个服务；P99 = 各环尾延迟叠加 | 异步化、缓存、BFF 聚合 |
| 无幂等重试 | 超时重试产生重复订单/重复扣款 | 幂等键 + 去重表（EXP-03/09 模式） |
| 无预算超时 | 下游变慢拖垮上游线程/连接池 | 总时间预算 + 隔离（EXP-11/12） |
| 上帝网关 | 业务逻辑堆在网关，网关成为发布瓶颈 | 网关只做横切 |
| 过早 Mesh / 过度拆分 | 3 个服务先上 Mesh；单体拆成 20 个"纳米服务" | 先用证据证明边界与痛点，再引入基础设施 |

## 7. 与本项目的关系：已实测能力 → 微服务迁移地图

| 微服务关注点 | 本项目对应实测 | 迁移结论 |
|---|---|---|
| 幂等与重试安全 | insert-first 幂等（EXP-03）；Inbox 去重（EXP-09） | **直接迁移**，服务内/跨服务同构 |
| 超时预算与准入 | 三层准入（EXP-11） | **直接迁移**，跨进程后更关键 |
| 熔断 / 隔离 / 降级 | 依赖隔离链（EXP-12） | **直接迁移**，跨进程隔离更彻底 |
| 可靠事件 | Outbox/Inbox、反压、Kafka HA（EXP-09/10/17） | **直接迁移**，即微服务数据一致性主路径 |
| 发布与回滚 | 发布门禁 + 回滚 + expand/contract（EXP-15） | **直接迁移**；微服务需在契约层补兼容性检查 |
| 可观测性 | request_id 贯穿 + 告警闭环（EXP-09/19） | **直接迁移**，需补分布式追踪后端 |
| 数据 HA / DR | MySQL 切主、Kafka 故障、独立恢复（EXP-16/17/18） | 机制可直接复用，但**每服务独立库 = N 倍 HA/备份运维成本**，是拆分前必须算的账 |
| 注册 / 配置对接 | K8s 原生路线实例：Service/DNS 发现 + env/ConfigMap 冻结值，零代码侵入 | 平台原生机制可直接沿用；权重路由与配置热更新未做，未测不宣称 |
| 服务拆分与边界 | 未做（模块化单体） | 本文通用实践参考；属 roadmap 选做 |
| 契约治理 / 服务网格 / 追踪后端 | 未做 | 未测不宣称 |

**诚实边界**：本文是主流实践对照与迁移参考，不代表本项目已具备微服务能力；本项目已实测的
是"单服务内如何把正确性、弹性、可观测性做扎实"——这恰是拆分成微服务的前置条件，而不是其
替代品。

## 8. 参考资料

1. [microservices.io：Pattern Language](https://microservices.io/patterns/index.html)
   — 微服务模式索引（数据一致性、通信、部署等）。
2. [Martin Fowler：Microservices](https://martinfowler.com/articles/microservices.html)
   / [MonolithFirst](https://martinfowler.com/bliki/MonolithFirst.html)
   / [StranglerFigApplication](https://martinfowler.com/bliki/StranglerFigApplication.html)
   — 微服务定义、单体优先与渐进演进。
3. [Microsoft Azure Architecture Center：Cloud Design Patterns](https://learn.microsoft.com/en-us/azure/architecture/patterns/)
   — Retry / Circuit Breaker / Bulkhead / Saga 的标准定义。
4. [Google SRE Book：Service Level Objectives](https://sre.google/sre-book/service-level-objectives/)
   — SLO 与症状告警的来源。
5. [Kubernetes：Disruptions](https://kubernetes.io/docs/concepts/workloads/pods/disruptions/)
   — PDB、探针与发布中断边界。
6. [OpenTelemetry](https://opentelemetry.io/docs/) — 跨服务 trace/metrics/log 关联标准。
7. [Istio](https://istio.io/latest/docs/) / [Envoy](https://www.envoyproxy.io/docs/envoy/latest/)
   — 服务网格能力与引入代价参考；数据面重试/超时/熔断/连接池机制来源。
8. [Conway's Law（Fowler）](https://martinfowler.com/bliki/ConwaysLaw.html) 与
   《Team Topologies》— 组织与架构边界。
9. [go-zero](https://go-zero.dev/) / [Kratos](https://go-kratos.dev/) — Go 微服务框架官方文档
   （服务发现与配置中心集成）；[Nacos](https://nacos.io/) / [Polaris](https://polarismesh.cn/)
   — 注册与配置中心产品。
10. 项目内部：`docs/design/distributed-transactions.md`（跨服务一致性方案）、
   `docs/design/architecture.md`（本项目实测基线与 ADR）、`docs/design/system-models.md`
   （五大模型）、`docs/roadmap.md` §1.1（选做边界）。
