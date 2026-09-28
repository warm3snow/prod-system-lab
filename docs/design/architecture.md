# Flash Order 系统架构文档（毕业版）

> 基于 19 个实验（EXP-01～19）的实测证据汇总。所有容量、延迟、RTO/RPO 数字均来自
> `docs/experiments/` 各实验报告，标注了环境档位；未测项不宣称。
>
> 一句话架构：**模块化单体（Go）+ InnoDB Cluster 单主 ×3 + Router ×2 + KRaft ×3 +
> Redis 纯缓存 + K8s 声明式部署 + Prometheus/Grafana/k6——事件真相在 MySQL
> （Outbox/Inbox 同事务），Kafka 与 Redis 都是可重建、可丢弃的加速层。**

## 1. 系统概述

| 项 | 内容 |
|---|---|
| 业务 | Flash Order 简版订单系统：商品/展示库存查询、下单、订单查询、异步后置任务（受理通知投影） |
| 业务模型 | 单 SKU × 单件/单；不补货、不取消、不退款；下单成功 = 订单与库存变更已提交 |
| 请求混合 | 商品/库存查询 80% : 下单 10% : 订单查询 10%（k6 开放模型固定到达率） |
| 技术栈 | Go（Gin+GORM）、MySQL 8.0、Redis 7.4、Kafka 3.9（KRaft）、Kubernetes、Prometheus/Grafana/Alertmanager、k6 |
| 环境档 | 日常档（单实例数据组件，容量 1000～2000 rps）/ HA 模拟档（3 成员集群同宿主机，600 rps） |
| 代码结构 | `cmd/`：order-api / outbox-relay / consumer / dependency-simulator / reconcile；`internal/`：api、store、cache、mq、relay、consumer、resilience、ratelimit、observability |

### 1.1 设计原则（全程不变量）

1. **同步下单语义不变**：下单成功响应意味着订单+库存+幂等+Outbox 已在同一 MySQL 事务内提交；网络超时 ≠ 订单失败，客户端用原幂等键重试/查询收敛。
2. **事件真相在 MySQL**：Outbox 与订单同事务；Kafka 是可重建的投递缓存（保留期 24h），Redis 是可丢弃的读加速层。
3. **一切有界**：在途请求、回源并发、失效队列、消费在途、积压水位、重试次数、时间预算全部有上界；超限走明确拒绝（429/503/504），不排队、不静默、不伪装成功。
4. **对账是唯一裁判**：库存差分守恒（Δorders+Δstock=0）+ 幂等无孤儿 + 事件 1:1:1（orders:outbox:inbox:notifications）+ 客户端成功响应账本逐单核验。
5. **未测不宣称**：单机模拟档不宣称宿主机级 HA；未注入的故障不写进保障范围。

## 2. 总体架构

### 2.1 架构图（HA 模拟档终态，EXP-17/18/19 冻结）

```mermaid
flowchart TB
    U["客户端 / k6（集群内 Pod，开放模型固定到达率）<br/>8:1:1 读写混合 · 幂等键 = user + key"]

    subgraph K8S["Kubernetes（单机 6核/16GB · HA 模拟档）"]
        API["order-api ×2（无状态 · 模块化单体）<br/>准入链（每副本）：总预算 读500ms/写1s<br/>→ 令牌桶 1500rps+burst300 → 在途上限 200<br/>（探针豁免；超限 429/503/504 分类拒绝）"]
        SIM["dependency-simulator<br/>非关键依赖 · 可控故障注入"]
        R[("Redis ×1 · 纯缓存无持久化<br/>TTL 600s / 负缓存 5s")]
        ST["本地 stale 旧值库 1024<br/>滑动续期"]

        subgraph EV["事件层（可重建）"]
            direction LR
            RELAY["outbox-relay<br/>轮询 500ms · 批 100 · acks=all"]
            K[("Kafka KRaft ×3<br/>orders 3 分区<br/>RF=3 · min.isr=2")]
            CONS["consumer<br/>8 worker · 在途 16<br/>watermark 提交"]
        end

        RT["mysql-router ×2（6446 rw / 6447 ro）<br/>bootstrap 产物烘焙 · 直跑模式"]
        IC[("MySQL InnoDB Cluster ×3（事件真相）<br/>单主 GR · BEFORE_ON_PRIMARY_FAILOVER<br/>多数派丢失 → 主动拒写")]
        PROM["Prometheus + Grafana + Alertmanager<br/>结构化日志 · request_id 全链路贯穿"]
    end

    BK["故障域外（宿主机）<br/>一致性备份 + binlog 归档<br/>+ 客户端成功响应账本"]

    U --> API
    API -->|"读 Cache Aside"| R
    R -.->|"故障→stale"| ST
    API -->|"写事务 / 读回源"| RT
    API -.->|"extra 依赖"| SIM
    RT --> IC
    IC -->|"Outbox PENDING"| RELAY
    RELAY --> K
    K --> CONS
    CONS -->|"Inbox 去重 · 同事务"| IC
    PROM -.->|"指标采集"| API
    IC -.->|"备份 / 账本"| BK
```

> 图中标注的是各层的**冻结关键参数**；完整保护链细节（回源合并/信号量/超时、写事务步骤、
> 熔断参数、降级语义）见 §2.3 分层职责树与 §3 核心数据流。

### 2.2 HA 实证档参考架构（overlay 设计稿，未执行，供对比学习）

> **定位**：实证档不是新架构，而是 §2.1 模拟档终态的**放置层 overlay**——同一套组件、
> 镜像（exp17a）、配置族（ADR-033/036）与全部应用层机制，只改 5 个变量：
> ①放置（跨节点/跨故障域）②入口（LB Service）③Router 镜像架构（原生，消除 qemu）④备份目标 ⑤连接预算。
> 依据 roadmap §3.1 实证档定义（副本跨独立宿主机、入口与 Router 不形成单实例瓶颈、
> 备份处于目标故障域外），逐项消除 §2.4 单点清单中的「单宿主机 / 共享存储」两项。
> **以下均为设计推算，未实测；任何容量/RTO 数字不得作为能力宣称，切换环境档后必须
> 重新建立容量基线（roadmap §7.2 纪律）。**

#### 2.2.1 拓扑与放置（1 控制面 + 3 worker，每 worker 一个故障域）

```mermaid
flowchart TB
    U["客户端 / k6（推荐集群外经 LB 施压）"]
    LB["LoadBalancer Service（声明式入口）<br/>实体 LB 在集群外/节点层（云 LB / MetalLB / ServiceLB）"]

    subgraph CP["控制面节点（k3s server · 非本轮故障目标；控制面 HA 属选做边界）"]
        PROM["Prometheus + Grafana + Alertmanager<br/>单副本边界不变 · emptyDir 改 PVC"]
    end

    subgraph N1["worker-1 · zone=az-a"]
        API1["order-api（准入链同 §2.1）"]
        RT1["mysql-router #1（原生镜像）"]
        MY1[("mysql-ic-0")]
        KF1[("kafka-i-1")]
        CONS["consumer"]
    end

    subgraph N2["worker-2 · zone=az-b"]
        API2["order-api（准入链同 §2.1）"]
        RT2["mysql-router #2（原生镜像）"]
        MY2[("mysql-ic-1")]
        KF2[("kafka-i-2")]
        RELAY["outbox-relay"]
        RED[("Redis ×1 + 本地 stale 库")]
        SIM["dependency-simulator"]
    end

    subgraph N3["worker-3 · zone=az-c"]
        API3["order-api（准入链同 §2.1）"]
        MY3[("mysql-ic-2")]
        KF3[("kafka-i-3")]
    end

    BK["备份存储（第 4 台机器 / NAS / 对象存储）<br/>backup.sh 机制不变 · 目标在全部 3 个故障域之外"]

    U --> LB
    LB --> API1
    LB --> API2
    LB --> API3
    MY1 -.-> BK
    MY2 -.-> BK
    MY3 -.-> BK
    PROM -.-> API1
```

> 组件间数据流——准入链 → 缓存五态 → 写事务 → Outbox → Relay → Kafka → Consumer → Inbox，
> 全部经 k8s Service/DNS 跨域路由（任何副本可互为对端），**与 §2.1 完全同构**；
> 本图只新增「放置」维度。放置规则：
> `mysql-ic` / `kafka-i` 按 `kubernetes.io/hostname` 硬反亲和（每节点至多 1 成员）→
> 任一节点故障恰好损失 1 成员，GR 多数派 2/3 与 KRaft quorum 2/3 存活；
> `order-api` 按 zone topologySpread（DoNotSchedule）→ 每域 1 副本，单节点故障剩 2 副本
> = PDB minAvailable=2；监控放控制面节点，避免与被观测目标同归于尽（EXP-19 教训）。

#### 2.2.2 节点放置与资源预算（每 worker 4C/8G，沿用同一本预算账纪律）

| 组件 | 放置 | 副本 | req | limit | 说明 |
|---|---|---:|---|---|---|
| order-api | 每区 1 | 3 | 1C/512Mi | 2C/1Gi | EXP-14 冻结形态回归（3 副本 + PDB 2；模拟档因单机 CPU 预算降为 2） |
| mysql-ic | 每区 1 | 3 | 250m/512Mi | 1C/1.5Gi | 配置族不变（ADR-033，故障态内存峰值预算） |
| kafka-i | 每区 1 | 3 | 250m/512Mi | 750m/1.5Gi | 配置族不变（ADR-036：Parallel + publishNotReadyAddresses） |
| mysql-router | az-a / az-b | 2 | 50m/64Mi | 500m/256Mi | **原生架构镜像**，limit 从 2C(qemu) 回落 |
| outbox-relay | az-b | 1 | 100m/128Mi | 250m/256Mi | 崩溃安全（PENDING 重投），best-effort 分散 |
| consumer | az-a | 1 | 100m/128Mi | 250m/256Mi | 崩溃安全（旧位点重读 + Inbox 去重） |
| Redis（+stale 库） | az-b | 1 | 100m/64Mi | 250m/128Mi | 可丢弃哲学不变，不引入 Sentinel |
| dependency-simulator | az-b | 1 | 50m/64Mi | 100m/128Mi | 非关键依赖 |
| 监控栈 | 控制面节点 | 1 | ~500m/512Mi | — | 单副本边界不变；emptyDir→PVC 减少重启丢历史 |
| k6（压测期） | 集群外（推荐） | — | 2C/1Gi | — | LB 入口下外部施压不再受 port-forward 限制（ADR-008 的前提已变） |

- **每 worker req 合计**：az-a ≈ 1.65C、az-b ≈ 1.8C、az-c ≈ 1.5C——均低于 4C 的 60% 水位
  （EXP-11 纪律：requests 合计必须 < 物理核）；内存 limit 合计 ~4.5Gi/8G 节点，
  按 EXP-17 先例实际占用 ~60%。
- **连接预算重算**：API 25×3 + Relay 4 + Consumer 16 = 95；95/151 = 63% 超出 60% 舒适水位
  → **`max_connections` 151→200**（my.cnf ConfigMap 单行变更），95/200 = 47.5% ✓，
  并为 Router 自身连接池留出余量。
- **存储**：k3s 默认 local-path 即满足——每 worker 独立磁盘天然构成独立故障域
  （这正是模拟档「共享 local-path 单点」的消除方式，无需引入网络卷）。

#### 2.2.3 变更清单：不变项与文件级 diff（可直接作为 kustomize overlay）

**不变项（机制与拓扑解耦的证据）**：Go 代码与镜像（exp17a）、全部 env 冻结值（§4.2 表）、
GR 配置族与 Router bootstrap 产物烘焙方式（ADR-033）、Kafka 配置族（ADR-036）、
DB_DSN（Service 名不变）、SLO 口径、对账器/账本、压测脚本、release.sh 发布门禁、
backup.sh / restore.sh 备份恢复机制（仅改目标路径参数）。

| 对象 | 模拟档终态 | 实证档 overlay | 依据 |
|---|---|---|---|
| `ha/mysql-innodb-cluster.yaml` | GR 配置族 | + topologySpread + 反亲和（见下）；ConfigMap `max_connections: 200` | ADR-033 不变 |
| `ha/kafka-kraft.yaml` | Parallel + publishNotReadyAddresses | + 同款亲和性 patch | ADR-036 不变 |
| mysql-router 镜像 | amd64 经 qemu（~8× CPU 放大 = 600rps 缩尺根因） | 原生架构镜像（amd64 云节点，或自建 arm64 镜像） | EXP-16 记录的性能单点 |
| `base/all.yaml` order-api | replicas 2、spread 声明 ScheduleAnyway | **replicas 3 + PDB minAvailable 2** + spread 改 DoNotSchedule | EXP-14 冻结形态回归 |
| 入口 | k6 集群内直连 ClusterIP（数据面单点，已声明） | Service `type: LoadBalancer`（实现见 §2.2.3 注） | 云 LB：入口单点消除；MetalLB L2：降级为「VIP 单节点持有 + 故障转移」 |
| 备份目标 | 宿主机目录（卷故障域外） | 第 4 台机器 / NAS / 对象存储（3 个故障域外） | 脚本仅改路径 |
| 监控存储 | emptyDir | PVC（仍单副本） | 节点级丢历史仍是声明边界 |

```yaml
# 1) mysql-ic / kafka-i StatefulSet 追加（两处同款，label 按组件替换）：
spec:
  template:
    spec:
      topologySpreadConstraints:
        - maxSkew: 1
          topologyKey: topology.kubernetes.io/zone
          whenUnsatisfiable: DoNotSchedule      # 模拟档为声明式 ScheduleAnyway，实证档强制
          labelSelector:
            matchLabels: { app: mysql-ic }
      affinity:
        podAntiAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:  # 每节点至多 1 成员
            - labelSelector: { matchLabels: { app: mysql-ic } }
              topologyKey: kubernetes.io/hostname

# 2) order-api：replicas 3；PDB minAvailable 2；同款 zone spread（DoNotSchedule）

# 3) 入口：
apiVersion: v1
kind: Service
metadata: { name: order-api-lb }
spec:
  type: LoadBalancer        # 仅声明；实体 LB 不由 k8s 提供（见下方注）
  selector: { app: order-api }
  ports: [ { port: 8080, targetPort: 8080 } ]

# 4) MySQL ConfigMap：max_connections: 200   # 连接预算 95 ≤ 200×60%=120 ✓
```

> **注：`type: LoadBalancer` 只是声明，实体 LB 在集群外/节点层**。云上由 CCM 供应
> 真实 LB（后端 = 各节点 nodePort，LB 自身 HA）；裸金属需自备实现，二选一：
> MetalLB（controller/speaker 只做 VIP 分配与宣告，**不做代理**，转发仍走节点
> kube-proxy/IPVS；L2 模式同一时刻单一节点持有 VIP = 故障转移而非并行入口，
> 真多入口需 BGP+ECMP）或 k3s 自带 ServiceLB（以各节点 IP 为外部地址，无 VIP；
> 启用 MetalLB 需 `--disable servicelb`，两者互斥）。**k6 集群外施压的前提是
> k6 所在网络可达该入口**——裸金属档需与 VIP 同网段/可路由，列入部署前验证项。

#### 2.2.4 部署 Runbook（增量步骤，流程复用 EXP-16/17 手册）

1. **建集群**：1 控制面 + 3 worker（k3s `server` + `agent`×3；控制面 HA 属选做边界）；
   `kubectl label node <n> topology.kubernetes.io/zone=az-a|az-b|az-c`。
2. **存储确认**：每 worker 独立磁盘 local-path（k3s 默认即满足）；监控栈落控制面节点。
3. **部署 base**（Redis / dep-sim / 监控）——清单不变。
4. **MySQL HA**：apply `ha/mysql-innodb-cluster.yaml`（含亲和性）→ 引导 Job 与 EXP-16
   手册相同（mysqlsh createCluster + addInstance + bootstrap 产物烘焙）→ 确认 3/3 ONLINE、
   成员分布 3 节点（`kubectl get pods -o wide` 验证反亲和生效）。
5. **Router**：原生镜像 ×2 → 验证 6446 读写与元数据缓存切换。
6. **Kafka HA**：apply `ha/kafka-kraft.yaml`（含亲和性）→ relay/consumer 指向新 headless
   成员列表（EXP-17 手册流程不变；事件真相在 Outbox，新集群从空 topic 起算，对账窗口单独起算）。
7. **应用**：`base/all.yaml` order-api replicas 3 + PDB + LoadBalancer Service；DB_DSN 不变。
8. **冻结环境后重基线**（roadmap §7.2）：先跑 D1 复测确认 SLO 与容量，再按 §2.2.5 逐项重验。

#### 2.2.5 重验清单与预期（映射既有实验场景；预期均为推算）

| 重验场景 | 模拟档实测 | 实证档新增验证点 | 预期（推算） |
|---|---|---|---|
| EXP-14 场景 C 节点硬故障 | **全停**（单机无第二调度目标，只能标注模拟） | cordon worker-1 → Pod 重调度至 az-b/c，业务持续 | 单节点故障 0 丢失，剩余 2 副本 = D4 已验证形态 |
| EXP-16 F2 主库切换 | GR 0.6s；客户端写恢复 20-30s（Router 元数据+连接池主导） | 跨节点真实故障检测/选举 RTT | RTO 量级不变（局域网 RTT），绝对数字必须重测 |
| EXP-17 G2/G2b Broker 强杀 | 拒写 + STS 重建后 30-40s 排空 | 跨节点 STS 重建 | 语义不变（acks=all/min.isr 机制与拓扑无关） |
| EXP-19 D4 剩余容量 | 0.19%（1 api + 1 router，qemu） | 真实跨域剩余容量 | 原生 Router 下显著优于 qemu 数字 |
| EXP-19 D3 长稳 | 相变塌陷（T+40min 起 TPS=0） | 塌陷条件是否消失 | 回源通道 ~100/s → 原生预计 ~10×，需求 33/s ≪ 容量，塌陷条件消失；仍建议 TTL 600s→6000s 落实设计期公式 |
| 容量基线 | 600 rps（qemu 缩尺） | 全档重基线 | 预期回归日常档 1000-1200 rps 量级；写 P99 预期从 337ms 回归 ~40ms 量级 |

**仍不在范围（诚实边界）**：控制面/etcd 故障（单控制面为声明边界）、整 AZ 故障与跨地域
多活、Kafka 异地复制、监控自身 HA、备份态 buffer pool 污染（mysqldump 机制不变，仅换目标；
XtraBackup 物理备份留作生产升级项，非实证档前提）。

### 2.3 分层职责树

```text
Flash Order 系统
├── 接入层
│   ├── k8s Service（ClusterIP）── 实验环境无独立 Ingress（已声明的单点边界）
│   └── 客户端契约：幂等写才重试（≤2次·退避+抖动·同键）；读/保护性拒绝不重试
├── 应用层 order-api ×2（无状态，可水平扩展读路径）
│   ├── 准入链：总时间预算 → 令牌桶 → 在途上限（探针豁免）
│   ├── 读路径：Cache Aside（hit/neg/miss/stale/reject 五态）
│   ├── 写路径：单 MySQL 事务（insert-first 幂等 + 订单 + Outbox + 末尾扣库存）
│   ├── 非关键依赖：隔离池 + 熔断 + 降级（核心校验不可熔断/降级）
│   └── 反压检查：Outbox PENDING ≥ 200000 → 503 backlog_limited
├── 缓存层 Redis ×1（可丢弃；Cache Aside）
│   ├── 正缓存 TTL 600s（HA 档，商品不可变）/ 库存失效路径保新鲜
│   ├── 负缓存 TTL 5s（防穿透）
│   ├── 本地 stale 库 1024 条（故障期第二级，滑动续期）
│   └── 失效：异步队列（1024 有界）→ DEL 失败 EXPIRE 1s → 主 TTL 兜底
├── 事件层（at-least-once + 幂等消费）
│   ├── outbox-relay：PENDING→Kafka(acks=all)→SENT；DEAD 显式告警可重放
│   ├── Kafka KRaft ×3：orders 3 分区 / RF=3 / min.isr=2
│   └── consumer：8 worker + 在途 16 + watermark 顺序位点提交
├── 数据层 MySQL InnoDB Cluster ×3 + Router ×2（事件真相）
│   ├── 单事务边界：库存+订单+幂等+Outbox / Inbox+通知副作用
│   ├── GR 单主：BEFORE_ON_PRIMARY_FAILOVER + unreachable_majority_timeout=5
│   └── 连接预算：25N+20 ≤ max_connections×60% → 副本数上限 5
├── 可观测性：Prometheus/Grafana/Alertmanager + 结构化日志 + request_id 贯穿
└── 灾备（故障域外）：一致性备份 + binlog PITR + 客户端账本 + 受控恢复 Runbook
```

### 2.4 组件清单（副本 / 资源 / 故障域 / 重建方式）

| 组件 | 副本 | CPU req/limit | 持久化 | 故障语义 | 重建方式 |
|---|---:|---|---|---|---|
| order-api | 2（HA 档） | 1核 / 2核 | 无 | 无状态，Pod 重建 30-105s | Deployment 拉起即可 |
| mysql-router | 2 | 50m / 2核(qemu) | 无 | 无状态代理，进程级冗余 | bootstrap 产物烘焙进 Secret/CM |
| mysql-ic | 3（STS） | 250m / 1核·1.5Gi | PVC 2Gi/成员 | 单主 GR，容忍 1 成员故障 | auto-rejoin；全灭需 `rebootClusterFromCompleteOutage` |
| kafka-i (KRaft) | 3（STS，Parallel） | 250m / 750m·1.5Gi | PVC 2Gi/成员 | RF=3/min.isr=2，容忍 1 副本 | STS 重建 + rejoin ISR |
| outbox-relay | 1 | 小预算（DB 池 4） | 无状态（状态在 DB） | 崩溃后 PENDING 重投 | Deployment 拉起 |
| consumer | 1 | 小预算（DB 池 16） | 位点在 Kafka | 崩溃后旧位点重读 + Inbox 去重 | Deployment 拉起 |
| Redis | 1 | 小 | 无（`--save ""`） | 纯缓存，故障=降级回源 | 恢复即冷缓存（重预热有代价） |
| dependency-simulator | 1 | 小 | 无 | 非关键，可熔断降级 | Deployment 拉起 |
| 监控栈 | 各 1 | — | emptyDir | 观测目标，不承诺自身 HA | kube-prometheus-stack |

**明确未解决的单点**：单宿主机（模拟档）、本地磁盘 PVC 共享故障域、qemu Router 性能放大、监控/Ingress 未做 HA、DR 档 MySQL 单实例（恢复≠HA 就绪）。

## 3. 核心数据流

### 3.1 同步下单（写路径，P99 337ms @HA 档 600rps）

```text
POST /api/orders（幂等键 user+key+paramHash）
  → 准入链：写预算 1s → 令牌桶 → 在途 → 反压水位检查（PENDING<200000）
  → MySQL 单事务（经 Router 6446）：
      ① INSERT 幂等占位（复合主键唯一约束串行化同键并发，1062→读回判重放/冲突）
      ② INSERT 订单（含 channel 默认值，expand 兼容）
      ③ INSERT outbox_events（event_id UUID，PENDING）── 与订单同事务
      ④ UPDATE 库存 SET stock=stock-1 WHERE sku=? AND stock>0  ← 放事务末尾（最小化热点行锁窗口）
      ⑤ COMMIT
  → 提交后：异步失效队列 DEL 缓存（满则丢弃，TTL 兜底）
  → 响应 201（重放 200；参数冲突 409；库存不足 409 业务拒绝；超预算 504）
```

- 死锁/锁等待（1213/1205）重试 ≤3 次，指数退避 ±抖动，受请求总预算约束（ADR-024）。
- **写路径不依赖 Redis/Kafka**——这是 Game Day 双故障下写路径存活的架构保证。

### 3.2 异步后置任务（事件链路，完成延迟 P99 1.34s @HA 档）

```text
Outbox(PENDING) → relay 轮询 500ms 批量 100 → Kafka(acks=all, key=event_id)
→ consumer 有界队列(16) → 8 worker 并发 → 单事务{INSERT inbox(event_id 主键) + INSERT 通知}
→ watermark 按分区顺序提交位点（不越过未完成/失败消息）
对账锚点：event_id 三段贯穿 outbox ↔ Kafka key/header ↔ inbox，1:1:1 可证
```

- 重复投递由 Inbox 主键去重吸收（at-least-once + 幂等消费 = 业务副作用恰好一次）。
- 消费失败不提交位点；毒丸显式跳过记录；DEAD（attempts≥100）告警 + SQL 可重放。

## 4. 高性能设计

### 4.1 读写分层与请求路径优化

| 层 | 手段 | 实测收益 | 出处 |
|---|---|---|---|
| 缓存 | Cache Aside，只缓存商品/展示库存（下单永远走 DB 事务） | 命中率 98.8%，DB select 2035→476/s（**-76%**），读 p95 7.8ms | EXP-07 |
| 回源保护 | singleflight 合并 + 信号量 12 + 200ms 等待 + 1s 独立超时 | 热点过期回源 **-92%**（140 vs 1787 次）；穿透压缩 96.7% | EXP-08 |
| 查询 | 游标分页（keyset `(created_at,id)`）替代 OFFSET 深分页 | 80.7ms → **0.4ms（200×）**，扫描 22.4万行 → ≤10 行 | EXP-06 |
| 连接池 | MaxOpenConns=25 甜点值（10 排队 p95 34ms；50 无收益） | p95 7.6ms，池等待 440（低） | EXP-06 |
| Go runtime | GOMAXPROCS 对齐 CPU limit（2 线程/2 核）；pprof 证明无代码热点（52% 网络 syscall） | 送达 1219→1993 rps（**+64%**） | EXP-05 |
| 消费端 | 批量事务（批 50 一个事务）+ 攒批位点提交（100ms，平均 19.7 条/批） | 消费 217→**550-650 msg/s**；完成延迟 P99 29.2s→538ms（**54×**） | EXP-10 |
| 事务 | 热点 UPDATE 移至事务末尾 + 价格普通读（去 FOR UPDATE） | 锁窗口 = 1 UPDATE + COMMIT，消除 P1 锁队列爆炸 | EXP-09 |
| 生产端 | 整批 WriteMessages（BatchTimeout 1s→50ms 默认陷阱修复） | relay ~1 msg/s → 满速 | EXP-09 |

### 4.2 关键配置参数表（性能相关，冻结值）

| 参数 | 值 | 依据 |
|---|---|---|
| `CACHE_TTL` / `NEG_CACHE_TTL` | 600s / 5s | HA 档商品不可变；库存靠失效路径保新鲜（EXP-16 调优） |
| `BACKFILL_MAX_CONCURRENCY` | 12 | < DB 池 25，为写路径保留连接预算 |
| `BACKFILL_ACQUIRE_TIMEOUT` / `BACKFILL_TIMEOUT` | 200ms / 1s | 有界等待与独立执行超时分离 |
| `STALE_MAX_ENTRIES` / `STALE_TTL` | 1024 / 60s | 本地旧值库有界 + 滑动续期（半 TTL 节流写锁） |
| `DB_MAX_OPEN_CONNS` | 25/副本（API）；Relay 4；Consumer 16 | 连接预算 25N+20 ≤ 151×60% |
| `REDIS_POOL_SIZE` | 128 | 20 在 4000 QPS 下耗尽（实测 GET 错误 12.7%），扩后消除 |
| `RATE_LIMIT_RPS/BURST` | 1500 / 300（单副本） | 集群总预算 = N × 1500，与下游预算联动核算 |
| `MAX_INFLIGHT` | 200（单副本） | 无队列，超过立即 503 |
| `READ_BUDGET` / `WRITE_BUDGET` | 500ms / 1s | 总截止时间，ctx 取消无用下游工作 |
| `CONSUMER_CONCURRENCY` / `MAX_INFLIGHT(消费)` | 8 / 16 | 批量事务 + 有界队列满暂停 fetch |
| `OUTBOX_BACKLOG_LIMIT` | 200000 | 覆盖突发 12 万 + 安全边际 |
| Kafka retention | 24h / 1.5GiB per broker | 磁盘预算 < PVC 2Gi；事件真相在 Outbox 可重放 |

### 4.3 实测性能基线（错误分类不计库存拒绝/限流）

| 工况 | 送达 | 读 P99 | 写 P99 | 失败率 | 出处 |
|---|---:|---:|---:|---:|---|
| 日常档·热缓存 | 2000 rps | ~8ms(p95) | 39.5ms | 0% | EXP-04/07 |
| 日常档·容量探测 | ~1993 rps | — | — | 0% | EXP-05 |
| HA 档·热缓存 | 600 rps | 77ms | 337ms | 0.001% | EXP-16 |
| HA 档·剩余容量（1api+1router） | 600 rps | 148ms(p95) | 553ms(p95，边缘) | 0.19% | EXP-19 D4 |
| HA 档·过载 150% | ~820 rps 有效 | 520ms(p95) | 1.17s(p95) | 1.69%（明确拒绝） | EXP-19 D2 |
| 事件完成延迟 | — | — | — | P99 1.34s | EXP-17 |

**已知否定结论（EXP-19 D3，2h 长稳）**：TTL 600s 稳态过期需求 33/s ≈ qemu 回源通道容量
24-52/s 的**零余量设计**导致相变塌陷——热缓存相（~6min，60 TPS）→ 回源刀锋均衡相
（~34min，16-20 TPS）→ 写路径塌陷相（T+40min 起 TPS=0，全部撞 1s 截止线）。
短窗口测试（≤12min）结构上不可见。**修复方向**（未纳入冻结版本）：TTL 600s→6000s
（过期需求降至 3.3/s）、原生 arm64 Router 扩回源通道、或常驻预热——任一项使
需求/容量 << 1，塌陷条件消失。设计期必须核算**缓存可持续性公式：键空间/TTL ≪ 回源通道容量**。

## 5. 高并发设计

### 5.1 准入控制（三层防线，每副本）

```text
请求 → [① 总时间预算] 读500ms/写1s（ctx 贯穿下游，超时取消无用工作）
     → [② 令牌桶] 1500 rps + burst 300 → 429 rate_limited
     → [③ 在途上限] 200（无队列）→ 503 overloaded
     → 业务处理 → 超预算 → 504 deadline_exceeded
     探针（healthz/readyz）豁免①②③——过载保护不能杀死探针造成二次放大
```

**实测**：3000 rps 过载对照——无准入时客户端失败 96%、重试放大 1.19×、压测机被拖垮；
有准入时 50% 干净 429（18ms 内返回）、系统错误率 0.041%、重试放大 1.001×。

### 5.2 安全重试（防自我放大）

| 层 | 策略 |
|---|---|
| 存储层 | 仅 1213/1205 可重试；≤3 次；指数退避 25ms×2^(n-1) ±50% 抖动；受请求总预算约束 |
| 客户端 | 仅幂等写 + status 0/5xx；≤2 次；退避+抖动；同幂等键（服务端 200 重放吸收） |
| 不重试 | 读路径、429/503/409 保护性拒绝、幂等冲突 |

**实测**（30s 行锁注入）：无写预算时局部锁故障被放大为全链路抖动（池饱和→readyz 失败→
15.2s 长尾）；加 1s 总预算后同一故障变为「写路径 504 明确分类 + 读路径基本无损」。

### 5.3 异步削峰与反压（双预算）

| 机制 | 设计 | 实测 |
|---|---|---|
| 队列吸收 | Outbox→Kafka 削峰后置处理；回放口径不计真实下单 TPS | 突发 12 万事件全额吸收，峰值积压 107600（模型偏差 2.8%），排空 ~105s（偏差 3%） |
| 消费并行 | 8 worker + 批量事务；**实例数扩展无效**（瓶颈在共享 MySQL fsync，550-650 msg/s 封顶） | 2/3 实例无收益（510/457 vs 550-650）——加实例前先确认瓶颈层 |
| 有界在途 | 消费队列 16 满则暂停 fetch——下游变慢时消费压力自动收缩，积压留在 Kafka/Outbox（有磁盘预算） | 中断重读 5.7 万条（dup 风暴）后自动收敛 lag=0，零重复副作用 |
| 业务反压 | Outbox PENDING ≥ 200000 → 新下单 503 `backlog_limited`（拒绝输入而非暂停 Relay） | 水位 30000 测试：积压封顶 30227，拒绝 27933 精确对账，水位回落自动恢复受理 |
| 磁盘预算 | retention 24h/1.5GiB 先到先删——已消费事件可删，真相在 Outbox | Kafka 删段无损 |

### 5.4 弹性扩缩容模型

| 路径 | 结论 | 证据 |
|---|---|---|
| 读路径 | **水平扩展线性有效**：纯读 1→2 副本，3000 rps P99 15→50ms；限流预算随副本线性放大 | EXP-13 E1 |
| 写路径 | **扩容无效甚至有害**：P1 单行锁 ~150-200 TPS 串行点；2 副本 2000rps 时锁队列 40 深、写 P99 494ms→1.02s——扩容移除了限流保护，把过载从入口搬到 DB | EXP-13 E1 |
| HPA | CPU 指标误扩（DB 锁等待烧 CPU 被当负载信号）；5 副本反而 44.9% 失败。maxReplicas=5 由连接预算硬约束（25N+20≤151）；requests 必须为真实用量（1核） | EXP-13 E2 |
| 最终策略 | HA 档固定 2 副本（读靠缓存承接）；HPA 机制已验证但停用至写路径瓶颈显式化 | ADR-027/029 |

### 5.5 全局资源预算表（扩容/发布/故障共用一本账）

| 预算 | 公式/值 | 约束对象 |
|---|---|---|
| MySQL 连接 | API 25×N + Relay 4 + Consumer 16 = 25N+20 ≤ 151×60% → **N≤5** | 副本数上限（含发布期新旧共存） |
| 限流 | 1500 rps × N（单实例令牌桶，无全局协调） | 入口总预算 |
| 回源 | 12 × N（singleflight 仅单进程，多副本按副本数放大） | DB/Router 保护 |
| 依赖隔离 | 8 / 副本 / 依赖（按依赖分账，禁止共享池） | 非关键依赖 |
| CPU request | 节点合计 ≈ 5.1/6 核（85%）——**requests 合计超物理核 = VM 崩溃**（EXP-11 实测） | 调度与稳定性 |
| 内存 limit | 按**三档**评估：正常态 / 故障态（切主峰值 ~2× 稳态）/ 备份态（dump 扫表+归档污染） | EXP-16/18 实证 |

## 6. 高可用设计

### 6.1 故障场景矩阵（全部实测，含 RTO/失败率）

| 故障场景 | 注入方式 | 业务表现 | 恢复时间 | 数据完整性 | 出处 |
|---|---|---|---|---|---|
| Pod 优雅退出（SIGTERM） | `delete pod`（800rps 负载中） | 失败 0.002%（2/96000），窗口 ~2s（端点摘除竞态） | 新 Pod Ready ~60s | 0 丢失，1:1:1 | EXP-14 |
| Pod 突然中断（SIGKILL） | `delete --force --grace=0` | 失败 0.01%，窗口 ~2-3s，剩余副本承接 | ~105s（重调度+启动） | 0 丢失 | EXP-14 |
| 容器内崩溃 | kill 主进程（Pod 保留） | 失败 0.04%（探针摘流延迟 5s×n 主导） | restartPolicy 重启 40-60s | 0 丢失 | EXP-14 |
| 节点维护驱逐 | Eviction API + PDB minAvailable=2 | 第 1 个驱逐放行、第 2 个 **429 拒绝**、恢复后自动放行 | — | — | EXP-14 |
| 过载 3000 rps（1.5-3×容量） | 到达率注入 | 50% 干净 429；系统错误 0.041% | — | 守恒成立 | EXP-11 |
| 行锁 30s（DB 局部故障） | `FOR UPDATE; SLEEP(30)` | 有预算：写 504 明确分类，读基本无损 | 锁释放即恢复 | 守恒成立 | EXP-11 |
| 非关键依赖慢 2s / 全失败 | 模拟器注入 | 核心读写与基线无差别；依赖 36040 次短路（模拟器仅收 14 次调用）；降级 200+degraded 可观测 | 熔断关闭 ≤10s+探测 | 1:1:1 | EXP-12 |
| Redis 不可用 90s | scale→0 | **下单不受影响**；读 stale 降级/有界拒绝 503；失败 0.28%（100 SKU 工况） | 恢复后 stale→miss→hit 收敛，重建回源 ~8/s 有界无二次风暴 | 守恒精确成立 | EXP-08 |
| MySQL 主库强杀 | `delete pod --force`（600rps 持续下单） | 失败 3.01%（切换窗口 ~30s 写降速）；**GR 层 0.6s 切完，客户端写恢复 20-30s**（Router 元数据刷新+连接池替换主导） | RTO ≤60s 目标 ✓ | **0 已提交订单丢失**（BEFORE_ON_PRIMARY_FAILOVER）；旧主以 SECONDARY 回归无脑裂 | EXP-16 |
| MySQL 多数派丢失（3失2） | docker kill 2 成员 | `super_read_only=1`（T+21s），经 Router 明确失败——**正确拒写而非假成功** | 全灭需人工 `rebootClusterFromCompleteOutage` | 无假成功 | EXP-16 |
| Kafka Leader Broker 强杀 | `delete pod --force` | **下单零影响**（Outbox 同事务）；投递瞬时 PENDING ≤15；分区 Leader 20s 内切换 | 数据面 T+30-40s 恢复 | 零丢失零重复（66506 四表 1:1:1） | EXP-17 |
| Kafka 双 Broker 强杀（ISR=1<2） | force delete ×2 | `NotEnoughReplicas` **明确拒写**；元数据停摆（Coordinator 不可用）；PENDING 瞬时 658 条 | STS 重建后 T+37s 排空 | 终局 76713 四表 1:1:1 | EXP-17 |
| 组合 Game Day（Redis 停 + Pod 强杀） | 双注入（600rps×8min） | **写路径全程存活**（78% 成功，其余明确 504）；读路径有界拒绝（44% 总失败——超出读路径事前容错预算，工况迁移：10000 SKU 键空间 vs stale 库 1024） | Redis 恢复后冷缓存重预热，复测 0.05% 失败 | 账本 22275 单 0 lost 0 mismatch | EXP-19 |
| 坏版本发布 | BAD_MODE 镜像（下单 100% 500） | 错误率 10× 放大被告警/门禁识别 | 识别 ~85s；`rollout undo` 回滚 **14s** | 0 脏数据（注入点在事务前），幂等重试收敛 | EXP-15 |
| 原环境整体不可用 | 隔离数据层+应用层 | 见 §7 灾备 | RTO 2m49s / 7m38s | RPO 11128 单 / 0 | EXP-18 |

### 6.2 应用层 HA

- **副本与中断保护**：HA 档 2 副本（EXP-14 曾以 3 副本验证）；PDB minAvailable 约束自愿
  中断（不阻止硬故障与直接删除）；滚动策略 maxSurge=0/maxUnavailable=1（节点 CPU request
  预算不支持 surge）；topologySpreadConstraints 已声明（单机无实际分散效果，多节点档生效）。
- **优雅退出**：SIGTERM → 摘流 → 在途请求 grace 期完成 → 退出；端点摘除竞态窗口 ~2s
  不可消除，由客户端幂等重试吸收（追求零失败窗口复杂度不成比例）。
- **发布可用性**：以**客户端失败率（含 connection refused——服务端指标不可见）**衡量；
  发布窗口实测 0.39%；版本变更单一 revision（image+env 同批 apply）。

### 6.3 数据层 HA（MySQL InnoDB Cluster + Router）

```text
order-api/relay/consumer ── DB_DSN → mysql-router Service（×2，直跑模式）
  → 6446 读写（路由 PRIMARY）/ 6447 只读（实验未用读写分离）
  → InnoDB Cluster：mysql-ic-0/1/2（单主 GR，多数派 2/3，每成员独立 PVC）
```

| 配置 | 值 | 目的 |
|---|---|---|
| `group_replication_consistency` | `BEFORE_ON_PRIMARY_FAILOVER` | 切主后新主先应用完积压再放开写入——无「已成功但查不到」 |
| `unreachable_majority_timeout` + `exit_state_action` | 5s + READ_ONLY | 多数派丢失主动拒写（默认 0 = 冒险续写，实测反例） |
| Router 运行模式 | bootstrap 产物烘焙进 Secret/CM，主容器直跑；全成员作 metadata servers（ttl 0.5s） | 消除启动路径单点（entrypoint 自引导绑定固定成员曾把 RTO 拖到 77s） |
| 探针 | liveness 容忍 150s | 防高负载/切主动荡下误杀 → 级联多数派失守 |
| 内存 limit | 1.5Gi（稳态 ~2 倍） | 切主是故障态峰值事件（稳态 768Mi 曾 OOM 新主） |
| SQL 兼容 | 副作用插入统一 `INSERT IGNORE`（禁 GORM `OnConflict{DoNothing}`——GR 上触发 Error 1869） | 单实例验证过的 SQL 到集群要重验 |

### 6.4 消息层 HA（Kafka KRaft）

| 配置 | 值 | 语义 |
|---|---|---|
| 拓扑 | KRaft combined ×3（broker+controller 同进程），`podManagementPolicy: Parallel` + headless Service `publishNotReadyAddresses: true` | quorum 引导约束（成员互连先于就绪） |
| Topic `orders` | 3 分区 / **RF=3** / **min.insync.replicas=2**（topic 级显式） | 容忍 1 副本故障可写；2 副本故障明确拒写（NotEnoughReplicas），不降级确认 |
| 生产者 | `acks=all`，key=event_id | 已确认写入至少 2 副本持久化 |
| 可用性取舍 | 不用 min.isr=1 换「2 故障仍可写」 | 「可用性让位于持久性」——禁止非同步副本强行选主 |

### 6.5 缓存降级与依赖隔离

- **Redis 是可选依赖**（ADR-014）：启动 Ping 失败保留客户端、读降级回源、就绪自动恢复；
  故障期读路径五态（hit/neg/miss/stale/reject），本地 stale 库滑动续期防「同步过期风暴」；
  重建受合并+信号量限制，无二次回源风暴。
- **非关键依赖**（ADR-025/026）：隔离（池 8 + 有界等待 50ms + 独立超时 200ms）→ 熔断
  （连续失败 5 次 → open 10s → half-open 探测并发 1）→ 降级（200 + `degraded:true` +
  `X-Dep` 头 + 指标）。**核心数据校验（库存/幂等）不允许熔断或降级**；核心依赖（MySQL）
  只有超时/预算/重试（EXP-11 口径）。
- **隔离按依赖分账**：慢依赖（2s）无隔离时核心读通过率仅 16%（6000 请求占满 200 在途槽位
  整整 60s）；隔离后模拟器仅收 14 次调用，核心路径与基线一致——**慢比失败更危险**。

### 6.6 发布与回滚

| 项 | 设计 | 实测 |
|---|---|---|
| 滚动发布 | maxUnavailable=1（可用 ≥ N-1）；发布前容量余量=副本数-1 | rollout ~60s，窗口失败 0.39%（connection refused，服务端不可见） |
| 发布门禁 | `tests/release.sh`：build → smoke → 幂等/库存回归 → set image（单一 revision）→ rollout → SLO 检查（瞬时 5xx>1% 触发自动 undo） | 全流程 exit=0 可重复 |
| 坏版本回滚 | `rollout undo`；变更必须原子化（image+env 两次 set 产生两个 revision，undo 只退一步——实测陷阱） | 识别 ~85s，回滚 14s，0 脏数据 |
| Schema 演进 | 只做 expand（新列带默认值，旧代码 INSERT 不报错）；contract（DROP COLUMN）与发布分离——「镜像回滚 ≠ 数据库回滚」 | 旧版本在新 schema 读写正常；DROP COLUMN 反例：新版本立即 1054 |

## 7. 灾备与恢复（DR）

### 7.1 备份体系（产物全部在故障域外）

```text
全量：mysqldump --single-transaction --source-data=2 --set-gtid-purged=ON
      （一致性快照 + 位点 + GTID 基准，三者锁内对齐）
增量：binlog 归档（tar + SHA256 → 宿主机）
账本：k6 LEDGER=1 逐单成功响应日志 → 故障域外（「成功订单不丢」的判定证据）
```

### 7.2 恢复流程（受控顺序 Runbook，ADR-038/039）

```text
DB 就绪（新 ns/新卷/GTID ON）→ 导入 dump → [PITR: binlog 重放，GTID 自动跳过已执行事务]
→ reconcile 对账（水位+守恒+账本）→ order-api（恢复写入）→ relay（建隔离 topic）
→ 确认 topic 存在 → consumer（每恢复代新消费组，FirstOffset 起）
```

- 重放范围 = PENDING ∪ SENT 未消费，保留原 event_id → 恢复的 Inbox 去重吸收重复投递。
- 禁止复用旧 topic/旧组（旧事件污染、位点领先于恢复数据）；依赖前置资源的组件禁止并发拉起
  （consumer 先于 topic 入组 = 0 分区分配且不自愈）。

### 7.3 RTO/RPO 实测（两档）

| 档位 | RTO | RPO | 主导项 |
|---|---|---|---|
| 仅全量备份 | **2min49s** | **11128 单**（备份点后 ~25min 窗口全部丢失，清单落盘） | 镜像拉起+建库（导入仅 7s） |
| 全量 + binlog PITR | **7min38s** | **0**（GTID 与源库故障前完全对齐，账本 strict lost=0） | binlog 重放 3min04s |
| 目标 | ≤30min | PITR 档 0 | 均达标 |

- **RPO 是结果不是口号**：同一故障、同一账本，两档恢复的差距用丢失清单说话。
- 备份有真实代价（dump 扫表挤占 buffer pool + 归档污染页缓存 + secondary OOM）——
  资源预算第三档：**备份态**；生产应改用物理备份（XtraBackup）+ 专用副本。
- DR 恢复完成 ≠ HA 就绪（DR 档 MySQL 单实例）；Kafka 复用原集群（机房级事件需独立集群，选做边界）。

## 8. 可观测性

| 类别 | 内容 |
|---|---|
| 指标 | RED（按 route 归一化）+ 业务（orders created/rejected/replayed/backlog_rejected）+ 资源（CPU 节流/内存/池等待）+ 队列（outbox 积压/年龄、kafka lag、消费在途）+ 缓存（hit/neg/miss/stale/reject、backfill wanted/executed）+ 准入（429/503/504 分类、令牌余量、在途）+ 依赖（熔断状态/降级计数） |
| 端口隔离 | metrics 独立端口 2112（抓取不污染业务 RED，利于 pprof 访问控制） |
| 关联 | request_id 贯穿 HTTP 日志 → Outbox → Kafka header → Consumer 日志；traceparent 透传（预留 OTel） |
| 告警 | 症状（错误率/P99/504 比例）+ 容量（限流>100/s、在途>80%、CPU 节流）+ 队列（Outbox 积压/停滞/DEAD、Kafka 磁盘>80%、消费停滞）+ 依赖（熔断 open>2min）；已验证「触发-送达-恢复」全链路（Game Day 三条告警实测） |
| 对账工具 | `cmd/reconcile`：snapshot（事务化水位）/ check（7 项集合一致 + 差分守恒 + 账本逐单）/ replay-scope（DR 重放范围） |

## 9. 能力-实验映射（验收矩阵摘要）

| 能力 | 结论 | 关键证据 |
|---|---|---|
| 正确性 | 通过 | 全程 1:1:1、差分守恒、幂等无孤儿（百万级订单对账） |
| 稳态性能 | 短窗口通过 / **2h 长稳否定**（相变塌陷，机制完整、修复方向明确） | D1/D4/D5 ≤12min 窗口达标；D3 塌陷 T+40min 起 TPS=0 |
| 突发与过载 | 通过 | 900rps 明确分类拒绝；突发 12 万全额吸收、排空模型偏差 3% |
| 依赖隔离 | 通过 | Game Day 读有界拒绝、写不受影响、DB 未被打穿 |
| 应用 HA | 通过 | 三类中断 0.002%～0.04% 失败；PDB 三态齐全 |
| 数据 HA | 通过 | MySQL 切主 30s/0 丢失；Kafka 拒写+排空/0 丢失 |
| 安全发布 | 通过 | 新旧共存 + 回滚 14s + expand/contract 实证 |
| 灾难恢复 | 通过 | RTO 2m49s/7m38s；RPO 0/11128 两档实测 |
| 运维闭环 | 通过 | 告警触发-送达-恢复全程验证 |

## 10. 边界与限制（诚实清单）

1. **HA 模拟档**：MySQL/Kafka 各 3 成员同宿主机、同 local-path 存储——验证了软件故障转移
   语义（选主/拒写/多数派/一致性等待），**不能证明宿主机级/可用区级 HA**（实证档参考
   形态见 §2.2，未执行）。
2. **qemu Router**（无 arm64 镜像）：HA 档全部延迟/容量数字含 ~8× CPU 模拟放大，绝对值
   不可外推；600 rps 缩尺来自 Router 而非 MySQL 集群。
3. **长稳否定结论待修复**：TTL 600s/回源通道零余量设计导致 2h 相变塌陷；修复
   （TTL 6000s / 原生 Router / 常驻预热）后需重跑 D3 复验。
4. **Game Day 组合边界**：10000 SKU 键空间 × stale 库 1024 × 回源 ~100/s 的乘积超出读路径
   事前容错预算——单故障结论必须登记工况边界；一次 Game Day ≠ 全年可用性 SLO。
5. **不在范围**：真实支付/身份/安全治理、分库分表、跨地域多活、Service Mesh、自建 K8s
   控制面 HA、全栈节点故障（含控制面/共享存储）演练、Kafka 异地复制。

## 11. ADR 索引

| ADR | 决策 | 出处 |
|---|---|---|
| 005/006 | insert-first 幂等 + 复合主键唯一约束；死锁有限重试 | EXP-03 |
| 007/008 | RED 按 route 归一化；集群内 k6 施压 | EXP-04 |
| 009/010 | GOMAXPROCS 对齐 CPU limit；profile 证据先行 | EXP-05 |
| 011/012 | 游标分页；连接预算 25N+20 ≤ 60% | EXP-06 |
| 013/014 | Cache Aside + TTL/负缓存；Redis 可选依赖 | EXP-07 |
| 015/016/017 | 回源保护链；异步失效；本地 stale 库 | EXP-08 |
| 018/019 | Outbox/Inbox 同事务；INSERT-only 副作用 | EXP-09 |
| 020/021 | 有界在途 + watermark 提交；积压双预算 | EXP-10 |
| 022/023/024 | 三层准入；探针豁免；安全重试口径 | EXP-11 |
| 025/026 | 依赖隔离→熔断→降级；连续失败计数熔断 | EXP-12 |
| 027/028 | 读扩写不扩；requests=真实用量 | EXP-13 |
| 029/030 | 固定副本+滚动策略+PDB；节点实验标注模拟档 | EXP-14 |
| 031/032 | 发布门禁+自动回滚；客户端失败率口径 | EXP-15 |
| 033/034/035 | MySQL HA 配置族；INSERT IGNORE；全灭恢复 | EXP-16 |
| 036/037 | Kafka HA 配置族；禁止共享名资源 | EXP-17 |
| 038/039 | 备份/PITR 主线；恢复受控顺序 | EXP-18 |
