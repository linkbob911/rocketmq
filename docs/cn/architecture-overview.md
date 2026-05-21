# Apache RocketMQ 项目架构与核心链路分析

> 基于仓库 `linkbob911/rocketmq`，版本 **5.2.1-SNAPSHOT**

---

## 一、整体架构总览

RocketMQ 是一个分布式消息和流处理平台，采用经典的 **Broker-centric** 架构。系统由以下核心角色组成：

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                           RocketMQ 整体架构                                      │
│                                                                                 │
│  ┌──────────┐  ┌──────────┐        ┌──────────────────────────────────────────┐  │
│  │ Producer │  │ Producer │        │            NameServer Cluster            │  │
│  │  Group   │  │  Group   │        │  ┌──────────┐  ┌──────────┐             │  │
│  └────┬─────┘  └────┬─────┘        │  │ NameSrv1 │  │ NameSrv2 │  ...        │  │
│       │              │              │  └──────────┘  └──────────┘             │  │
│       │   ┌──────────┘              └─────────┬────────────────┬─────────────┘  │
│       │   │  ① 查询路由                        │                │                │
│       │   │  ② 发送消息                        │ 心跳/注册       │                │
│       ▼   ▼                                   │                │                │
│  ┌─────────────────────────────────────────────┴────────────────┴──────────┐     │
│  │                          Broker Cluster                                │     │
│  │                                                                        │     │
│  │  ┌─────────────────────┐      ┌─────────────────────┐                 │     │
│  │  │   Broker-a (Master) │      │   Broker-b (Master)  │                │     │
│  │  │   BrokerId = 0      │      │   BrokerId = 0       │                │     │
│  │  ├─────────────────────┤      ├──────────────────────┤                │     │
│  │  │   Broker-a (Slave)  │      │   Broker-b (Slave)   │                │     │
│  │  │   BrokerId = 1      │      │   BrokerId = 1       │                │     │
│  │  └─────────────────────┘      └──────────────────────┘                │     │
│  └────────────────────────────────┬───────────────────────────────────────┘     │
│                                   │                                             │
│       ┌───────────────────────────┘                                             │
│       │ ③ 拉取消息                                                               │
│       ▼                                                                         │
│  ┌──────────┐  ┌──────────┐                                                     │
│  │ Consumer │  │ Consumer │                                                     │
│  │  Group   │  │  Group   │                                                     │
│  └──────────┘  └──────────┘                                                     │
│                                                                                 │
│  ┌──────────────────┐   ┌──────────────────┐  (5.x 新增)                        │
│  │     Proxy         │   │   Controller     │                                   │
│  │ (gRPC 接入层)      │   │ (选主/HA 管理)    │                                   │
│  └──────────────────┘   └──────────────────┘                                   │
└─────────────────────────────────────────────────────────────────────────────────┘
```

### 四大核心角色

| 角色 | 对应模块 | 职责 |
|------|---------|------|
| **NameServer** | `namesrv` | 轻量级注册中心，管理 Broker 路由信息。无状态、各节点间互不通信 |
| **Broker** | `broker` + `store` | 消息存储和转发核心，负责消息的接收、持久化、投递 |
| **Producer** | `client` (producer) | 消息生产者，从 NameServer 获取路由后，向 Broker 发送消息 |
| **Consumer** | `client` (consumer) | 消息消费者，从 Broker 拉取消息进行业务处理 |

5.x 版本新增：
| 角色 | 对应模块 | 职责 |
|------|---------|------|
| **Proxy** | `proxy` | gRPC 协议接入层，无状态代理转发给 Broker |
| **Controller** | `controller` | 基于 DLedger/JRaft 的选主服务，管理 Broker 主从切换 |

---

## 二、Maven 模块划分

```
rocketmq-all (根 pom)
├── client          # Producer/Consumer 客户端 SDK
├── common          # 公共工具类、常量、消息模型
├── broker          # Broker 服务端核心逻辑
├── store           # 消息存储引擎 (CommitLog, ConsumeQueue, IndexFile)
├── namesrv         # NameServer 服务
├── remoting        # 基于 Netty 的网络通信框架
├── proxy           # 5.x gRPC 代理层
├── controller      # 5.x Controller 选主服务
├── filter          # 消息过滤 (SQL/Tag)
├── acl             # 访问控制 (旧版)
├── auth            # 认证授权 (新版)
├── container       # 多 Broker 容器化部署
├── tieredstore     # 分层存储 (冷热数据分离)
├── srvutil         # 服务端工具类
├── tools           # 运维管理命令行工具
├── openmessaging   # OpenMessaging 标准适配
├── example         # 示例代码
├── test            # 集成测试
└── distribution    # 打包发布
```

---

## 三、核心组件深度剖析

### 3.1 NameServer — 路由注册中心

```
┌──────────────────────────────────────────────────────────┐
│                    NamesrvController                      │
│                                                          │
│  ┌─────────────────┐    ┌──────────────────────────────┐ │
│  │ NettyRemoting-  │    │      RouteInfoManager        │ │
│  │    Server        │    │                              │ │
│  │  (port 9876)    │    │  topicQueueTable             │ │
│  └───────┬─────────┘    │    topic → {broker→QueueData}│ │
│          │              │                              │ │
│  ┌───────▼─────────┐    │  brokerAddrTable             │ │
│  │ DefaultRequest- │    │    brokerName → BrokerData   │ │
│  │   Processor     │◄──►│                              │ │
│  │                 │    │  clusterAddrTable            │ │
│  │ ClientRequest-  │    │    clusterName → brokerNames │ │
│  │   Processor     │    │                              │ │
│  └─────────────────┘    │  brokerLiveTable             │ │
│                         │    brokerAddr → BrokerLive   │ │
│  ┌─────────────────┐    │    (心跳时间, Channel)         │ │
│  │  KVConfigManager│    │                              │ │
│  └─────────────────┘    └──────────────────────────────┘ │
│                                                          │
│  ┌───────────────────────────────────────────┐           │
│  │  BrokerHousekeepingService                │           │
│  │  (扫描不活跃 Broker, 默认 120s 超时剔除)     │           │
│  └───────────────────────────────────────────┘           │
└──────────────────────────────────────────────────────────┘
```

**关键数据结构** (`RouteInfoManager`):
- `topicQueueTable`: Topic → {BrokerName → QueueData} 路由映射
- `brokerAddrTable`: BrokerName → BrokerData (含 Master/Slave 地址列表)
- `clusterAddrTable`: 集群名 → Broker 名称集合
- `brokerLiveTable`: Broker 地址 → 存活信息 (心跳时间戳、Channel)

**工作机制**: Broker 每 30s 向所有 NameServer 发送心跳；NameServer 每 10s 扫描一次，剔除 120s 无心跳的 Broker。

---

### 3.2 Broker — 消息处理核心

```
┌──────────────────────────────────────────────────────────────────────────┐
│                          BrokerController                                │
│                                                                          │
│  ┌─────────────────┐   ┌───────────────────────────────────────────────┐ │
│  │ NettyRemoting-  │   │            Processor 链                       │ │
│  │    Server        │   │  ┌─────────────────────────────────────────┐ │ │
│  │  (port 10911)   │──►│  │ SendMessageProcessor   (消息发送)        │ │ │
│  │                 │   │  │ PullMessageProcessor   (Pull 消费)       │ │ │
│  │ (port 10909)    │   │  │ PopMessageProcessor    (Pop 消费, 5.x)   │ │ │
│  │ (VIP Channel)   │   │  │ AckMessageProcessor    (消息确认)        │ │ │
│  └─────────────────┘   │  │ EndTransactionProcessor(事务提交/回滚)    │ │ │
│                        │  │ AdminBrokerProcessor   (管理操作)        │ │ │
│  ┌─────────────────┐   │  │ ClientManageProcessor  (客户端管理)       │ │ │
│  │ BrokerOuterAPI  │   │  │ ConsumerManageProcessor(消费者管理)       │ │ │
│  │ (与 NameServer  │   │  └─────────────────────────────────────────┘ │ │
│  │  通信/注册心跳)   │   └───────────────────────────────────────────────┘ │
│  └─────────────────┘                                                     │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────────┐ │
│  │                     MessageStore (存储引擎)                          │ │
│  │  ┌──────────┐  ┌──────────────┐  ┌────────────┐  ┌──────────────┐  │ │
│  │  │ CommitLog│  │ ConsumeQueue │  │ IndexFile  │  │  HAService   │  │ │
│  │  └──────────┘  └──────────────┘  └────────────┘  └──────────────┘  │ │
│  └──────────────────────────────────────────────────────────────────────┘ │
│                                                                          │
│  ┌────────────────┐  ┌───────────────────┐  ┌─────────────────────────┐ │
│  │ ProducerManager│  │ ConsumerManager   │  │ ConsumerOffsetManager  │ │
│  │ (生产者连接管理)│  │ (消费者连接/心跳)  │  │ (消费进度管理)          │ │
│  └────────────────┘  └───────────────────┘  └─────────────────────────┘ │
│                                                                          │
│  ┌────────────────────┐  ┌────────────────────┐                         │
│  │ RebalanceLockMgr   │  │ PullRequestHold-   │                         │
│  │ (负载均衡锁)        │  │   Service (长轮询)  │                         │
│  └────────────────────┘  └────────────────────┘                         │
└──────────────────────────────────────────────────────────────────────────┘
```

---

### 3.3 Store — 存储引擎 (最核心)

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                        DefaultMessageStore                                    │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────────┐  │
│  │                           CommitLog                                     │  │
│  │                                                                         │  │
│  │  所有 Topic 的消息混合顺序写入，每个文件默认 1GB (MappedFile)               │  │
│  │                                                                         │  │
│  │  ┌───────────┐ ┌───────────┐ ┌───────────┐ ┌───────────┐               │  │
│  │  │ 00000000  │→│ 1073741824│→│ 2147483648│→│    ...     │               │  │
│  │  │ (1GB)     │ │ (1GB)     │ │ (1GB)     │ │           │               │  │
│  │  └───────────┘ └───────────┘ └───────────┘ └───────────┘               │  │
│  │                                                                         │  │
│  │  单条消息格式:                                                            │  │
│  │  ┌──────┬──────┬────────┬───────┬──────┬─────┬──────┬─────────────────┐ │  │
│  │  │TOTAL │MAGIC │BODY    │TOPIC  │BORN  │STORE│FLAG  │PROPERTIES ...   │ │  │
│  │  │SIZE  │CODE  │CRC     │LEN    │HOST  │HOST │      │                 │ │  │
│  │  │4B    │4B    │4B      │1/2B   │8/20B │8/20B│4B    │                 │ │  │
│  │  └──────┴──────┴────────┴───────┴──────┴─────┴──────┴─────────────────┘ │  │
│  └─────────────────────────────────────────────────────────────────────────┘  │
│                          │                                                    │
│            ReputService  │ 异步分发 (dispatch)                                 │
│                          ▼                                                    │
│  ┌────────────────────────────────┐   ┌──────────────────────────────────┐   │
│  │       ConsumeQueue             │   │          IndexFile               │   │
│  │                                │   │                                  │   │
│  │  每个 Topic 的每个 Queue       │   │  基于 Message Key 的 Hash 索引    │   │
│  │  一个独立的 ConsumeQueue 文件    │   │  支持按 Key + 时间范围查询消息     │   │
│  │                                │   │                                  │   │
│  │  ┌───────────────────────────┐ │   │  ┌──────────┬────────┬────────┐ │   │
│  │  │ CommitLog   │  Body  │Tag │ │   │  │Key Hash  │Phy Off │TimeDiff│ │   │
│  │  │ Offset (8B) │Size(4B)│(8B)│ │   │  │  (4B)    │ (8B)   │ (4B)  │ │   │
│  │  ├─────────────┼────────┼────┤ │   │  ├──────────┼────────┼────────┤ │   │
│  │  │  = 20 Bytes per unit      │ │   │  │  = 20 Bytes per unit       │ │   │
│  │  └───────────────────────────┘ │   │  └──────────┴────────┴────────┘ │   │
│  └────────────────────────────────┘   └──────────────────────────────────┘   │
│                                                                              │
│  ┌────────────────────────────────────────────────────────────────────────┐   │
│  │                         MappedFileQueue                                │   │
│  │  底层文件管理, 基于 mmap (内存映射) 实现零拷贝读写                         │   │
│  │  MappedFile: 每个物理文件对应一个 MappedFile, 通过 MappedByteBuffer      │   │
│  └────────────────────────────────────────────────────────────────────────┘   │
│                                                                              │
│  ┌──────────────────────────────────────────┐                                │
│  │          HAService (主从复制)              │                                │
│  │  Master → Slave 实时同步 CommitLog 数据    │                                │
│  │  同步模式: SYNC_MASTER / ASYNC_MASTER     │                                │
│  └──────────────────────────────────────────┘                                │
│                                                                              │
│  ┌──────────────────────────────────────────┐                                │
│  │         刷盘策略 (FlushDiskType)           │                                │
│  │  SYNC_FLUSH:  同步刷盘 (每条消息持久化)     │                                │
│  │  ASYNC_FLUSH: 异步刷盘 (批量持久化, 高性能)  │                                │
│  └──────────────────────────────────────────┘                                │
└──────────────────────────────────────────────────────────────────────────────┘
```

**存储设计核心思想**：
1. **CommitLog 顺序写**：所有 Topic 消息混合写入同一个 CommitLog，利用磁盘顺序写的高性能
2. **ConsumeQueue 随机读的索引**：按 Topic+QueueId 组织，每条记录仅 20B，作为 CommitLog 的逻辑索引
3. **IndexFile 按 Key 查询**：Hash 索引结构，支持按 Message Key 和时间范围查询

---

## 四、核心消息链路

### 4.1 消息发送链路 (Producer → Broker)

```
 Producer 端                                      Broker 端
┌──────────────────────┐                    ┌───────────────────────────────────┐
│ DefaultMQProducerImpl│                    │ SendMessageProcessor              │
│                      │                    │                                   │
│ 1. 查找 Topic 路由    │                    │ 6. 解析请求头                      │
│    (从 NameServer)    │                    │    (SendMessageRequestHeader)     │
│                      │                    │                                   │
│ 2. 选择 MessageQueue │                    │ 7. 校验 Topic/权限/消息合法性       │
│    (负载均衡:轮询/     │    Netty RPC       │                                   │
│     Hash/随机/        │    ──────────►     │ 8. 调用 MessageStore.asyncPut-    │
│     故障延迟)         │  SEND_MESSAGE      │    Message()                      │
│                      │                    │                                   │
│ 3. 消息编码+压缩     │                    │ 9. 返回 PutMessageResult           │
│                      │                    │    (物理 offset, 写入时间)          │
│ 4. 通过 MQClientAPI- │                    │                                   │
│    Impl 发送          │    ◄──────────     │ 10. 返回 SendResult                │
│                      │   SEND_RESULT      │                                   │
│ 5. 处理发送结果       │                    │                                   │
│   (重试/故障隔离)     │                    │                                   │
└──────────────────────┘                    └───────────────────────────────────┘
```

**发送模式**: 同步 (SYNC)、异步 (ASYNC)、单向 (ONEWAY)

**关键源码路径**:
- `client/.../impl/producer/DefaultMQProducerImpl.sendDefaultImpl()`
- `broker/.../processor/SendMessageProcessor.processRequest()`
- `store/CommitLog.asyncPutMessage()`

### 4.2 消息存储链路 (Broker 内部)

```
                     ┌──────────────────────────────────────────────┐
                     │            asyncPutMessage()                  │
                     └──────────────────────┬───────────────────────┘
                                            │
                                            ▼
                     ┌──────────────────────────────────────────────┐
                     │  1. topicQueueLock.lock(topicQueueKey)        │
                     │     (按 Topic+Queue 粒度加锁)                  │
                     └──────────────────────┬───────────────────────┘
                                            │
                                            ▼
                     ┌──────────────────────────────────────────────┐
                     │  2. assignOffset(msg)                         │
                     │     (分配逻辑 Queue Offset)                    │
                     └──────────────────────┬───────────────────────┘
                                            │
                                            ▼
                     ┌──────────────────────────────────────────────┐
                     │  3. putMessageLock.lock()                     │
                     │     (全局写锁: Spin 或 ReentrantLock)          │
                     └──────────────────────┬───────────────────────┘
                                            │
                                            ▼
                     ┌──────────────────────────────────────────────┐
                     │  4. MappedFile.appendMessage()                │
                     │     (追加写入 mmap 映射的内存)                  │
                     │     - 当前文件满 → 创建新 MappedFile            │
                     └──────────────────────┬───────────────────────┘
                                            │
                                            ▼
                     ┌──────────────────────────────────────────────┐
                     │  5. putMessageLock.unlock()                   │
                     └──────────────────────┬───────────────────────┘
                                            │
                              ┌──────────────┴──────────────┐
                              ▼                             ▼
               ┌──────────────────────┐       ┌──────────────────────┐
               │  6a. handleDiskFlush  │       │  6b. handleHA        │
               │                      │       │                      │
               │  SYNC: GroupCommit-   │       │  Master → Slave      │
               │    Service 同步等待    │       │  数据同步             │
               │  ASYNC: FlushReal-    │       │  SYNC_MASTER: 等待   │
               │    TimeService 异步   │       │  ASYNC_MASTER: 不等  │
               └──────────────────────┘       └──────────────────────┘
                              │                             │
                              └──────────────┬──────────────┘
                                             │
                                             ▼
               ┌───────────────────────────────────────────────────────┐
               │  7. ReputMessageService (异步线程)                     │
               │     持续扫描 CommitLog 新写入的消息, 分发到:             │
               │                                                       │
               │     ┌──────────────────┐  ┌──────────────────┐        │
               │     │   ConsumeQueue    │  │    IndexFile     │        │
               │     │   (逻辑队列索引)   │  │   (Key 索引)     │        │
               │     └──────────────────┘  └──────────────────┘        │
               └───────────────────────────────────────────────────────┘
```

### 4.3 消息消费链路 (Consumer ← Broker)

RocketMQ 支持两种消费模式：**Pull 模式** 和 **Push 模式** (本质是 Pull + 长轮询)。
5.x 新增 **Pop 模式** (服务端负载均衡)。

```
 Consumer 端                                        Broker 端
┌─────────────────────────────┐            ┌──────────────────────────────────┐
│ DefaultMQPushConsumerImpl   │            │ PullMessageProcessor             │
│                             │            │                                  │
│ 1. RebalanceService         │            │ 6. 根据 Topic+QueueId+Offset     │
│    (每 20s 重新负载均衡)      │            │    从 ConsumeQueue 查找           │
│    - 获取 Topic 全部 Queue   │            │    消息的物理位置                  │
│    - 按消费者数量分配 Queue   │            │                                  │
│                             │            │ 7. 从 CommitLog 读取              │
│ 2. PullMessageService       │            │    消息内容                       │
│    (不断拉取消息)             │  Pull Req  │                                  │
│                             │ ──────────►│ 8. 消息过滤                       │
│ 3. 组装 PullRequest         │            │    (Tag/SQL92)                   │
│    - Topic, QueueId         │            │                                  │
│    - 消费 Offset            │            │ 9. 如果没有新消息:                 │
│    - 过滤表达式              │            │    └─ 长轮询 (hold 住请求)         │
│                             │  Pull Resp │       PullRequestHoldService     │
│ 4. 收到消息后:              │ ◄──────────│       最多 hold 15s              │
│    - 放入 ProcessQueue      │            │       有新消息时立即唤醒            │
│    - 提交到消费线程池         │            │                                  │
│                             │            │ 10. 返回消息 + nextBeginOffset   │
│ 5. 消费完成后:              │            │                                  │
│    - 更新本地 Offset        │            │                                  │
│    - 定期上报 Offset 到      │ Offset上报 │                                  │
│      Broker                 │ ──────────►│ ConsumerOffsetManager            │
└─────────────────────────────┘            └──────────────────────────────────┘
```

**消费者负载均衡策略**:
- `AllocateMessageQueueAveragely` (平均分配)
- `AllocateMessageQueueByMachineRoom` (机房就近)
- `AllocateMessageQueueConsistentHash` (一致性 Hash)

---

## 五、网络通信层 (Remoting)

```
┌──────────────────────────────────────────────────────────────────────┐
│                      Remoting 模块                                    │
│                                                                      │
│  ┌───────────────────┐              ┌───────────────────┐            │
│  │  RemotingServer   │              │  RemotingClient    │            │
│  │  (接口)            │              │  (接口)            │            │
│  └───────┬───────────┘              └────────┬──────────┘            │
│          │                                   │                       │
│  ┌───────▼───────────┐              ┌────────▼──────────┐            │
│  │ NettyRemoting-    │              │ NettyRemoting-     │            │
│  │    Server          │              │    Client          │            │
│  └───────┬───────────┘              └────────┬──────────┘            │
│          │                                   │                       │
│          └────────────┬──────────────────────┘                       │
│                       │                                              │
│               ┌───────▼───────────┐                                  │
│               │ NettyRemoting-    │                                  │
│               │    Abstract       │                                  │
│               │                   │                                  │
│               │ - processRequest  │                                  │
│               │ - processResponse │                                  │
│               │ - invoke (Sync/   │                                  │
│               │   Async/Oneway)   │                                  │
│               └───────────────────┘                                  │
│                                                                      │
│  通信协议 (RemotingCommand):                                          │
│  ┌────────┬──────────┬──────────┬───────────┬─────────────────────┐  │
│  │ Length  │ Header   │ Header  │  Header   │       Body          │  │
│  │ (4B)   │ Length(4B)│ Data    │ (JSON/    │                     │  │
│  │        │          │ (var)    │ RocketMQ) │                     │  │
│  └────────┴──────────┴──────────┴───────────┴─────────────────────┘  │
└──────────────────────────────────────────────────────────────────────┘
```

---

## 六、高可用与主从复制

### 6.1 传统 Master-Slave 模式

```
┌─────────────────────┐         ┌─────────────────────┐
│   Broker Master     │  HA     │   Broker Slave       │
│   (BrokerId = 0)    │ ──────► │   (BrokerId = 1)     │
│                     │ 同步/异步│                      │
│  ┌───────────────┐  │ CommitLog│ ┌───────────────┐   │
│  │   CommitLog   │  │  数据流  │ │   CommitLog   │   │
│  └───────────────┘  │         │ └───────────────┘   │
│  ┌───────────────┐  │         │ ┌───────────────┐   │
│  │ ConsumeQueue  │  │         │ │ ConsumeQueue  │   │
│  └───────────────┘  │         │ └───────────────┘   │
│                     │         │                     │
│  写入 + 读取        │         │  只读 (消费降级)      │
└─────────────────────┘         └─────────────────────┘
```

### 6.2 Controller 模式 (5.x 自动主从切换)

```
┌──────────────────────────────────────────────────────────────────────┐
│                     Controller Cluster                                │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐               │
│  │ Controller-1 │  │ Controller-2 │  │ Controller-3 │               │
│  │  (DLedger/   │  │              │  │              │               │
│  │   JRaft)     │  │              │  │              │               │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘               │
│         │                 │                 │                        │
│         └─────────────────┼─────────────────┘                        │
│                           │ 选举 & SyncStateSet 管理                  │
│                           │                                          │
│         ┌─────────────────┼─────────────────┐                        │
│         ▼                 ▼                 ▼                        │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐               │
│  │ Broker-a     │  │ Broker-a     │  │ Broker-a     │               │
│  │ (Master)     │  │ (Slave)      │  │ (Slave)      │               │
│  │  epoch = 1   │◄─│              │  │              │               │
│  │              │  │              │  │              │               │
│  └──────────────┘  └──────────────┘  └──────────────┘               │
│                                                                      │
│  当 Master 宕机 → Controller 自动从 SyncStateSet 中选出新 Master       │
└──────────────────────────────────────────────────────────────────────┘
```

---

## 七、5.x Proxy 架构

```
┌──────────────┐     ┌──────────────────────────────────────────────┐
│  gRPC Client │     │                  Proxy                       │
│  (多语言 SDK)  │────►│                                              │
│              │     │  ┌─────────────────────────────────────────┐ │
└──────────────┘     │  │  GrpcMessingActivity                    │ │
                     │  │  ┌──────────────┐  ┌─────────────────┐  │ │
                     │  │  │ SendMessage- │  │ ReceiveMessage-  │  │ │
                     │  │  │   Activity   │  │    Activity      │  │ │
                     │  │  └──────────────┘  └─────────────────┘  │ │
                     │  │  ┌──────────────┐  ┌─────────────────┐  │ │
                     │  │  │ AckMessage-  │  │   RouteActivity  │  │ │
                     │  │  │   Activity   │  │                  │  │ │
                     │  │  └──────────────┘  └─────────────────┘  │ │
                     │  └─────────────────────────────────────────┘ │
                     │                    │                         │
                     │          转发请求到 Broker                    │
                     │                    │                         │
                     └────────────────────┼────────────────────────┘
                                          │
                                          ▼
                     ┌──────────────────────────────────────────────┐
                     │              Broker Cluster                  │
                     └──────────────────────────────────────────────┘
```

**Proxy 的价值**: 
- 多语言 gRPC 接入 (不再局限于 Java SDK)
- 无状态横向扩展
- 将客户端负载均衡上移到服务端 (Pop 消费模式)

---

## 八、Topic 与 Queue 的关系

```
                          Topic: OrderTopic
                               │
              ┌────────────────┼────────────────┐
              ▼                ▼                ▼
         Queue-0          Queue-1          Queue-2
      (Broker-a)       (Broker-a)       (Broker-b)
              │                │                │
              ▼                ▼                ▼
         ┌────────┐      ┌────────┐      ┌────────┐
         │Consume │      │Consume │      │Consume │
         │Queue   │      │Queue   │      │Queue   │
         │File    │      │File    │      │File    │
         └────────┘      └────────┘      └────────┘
              │                │                │
              ▼                ▼                ▼
         Consumer-1      Consumer-2      Consumer-3
         (Group-A)       (Group-A)       (Group-A)

  一个 Topic 的 Queue 分布在多个 Broker 上
  一个 ConsumerGroup 内的消费者平均分配 Queue
```

---

## 九、事务消息链路

```
  Producer                     Broker                    Producer
     │                           │                          │
     │  ① 发送 Half 消息          │                          │
     │  (PREPARE)                │                          │
     │ ─────────────────────────►│                          │
     │                           │ 写入 Half Topic           │
     │  ② Half 发送成功           │ (RMQ_SYS_TRANS_HALF)     │
     │ ◄─────────────────────────│                          │
     │                           │                          │
     │  ③ 执行本地事务             │                          │
     │  executeLocalTransaction  │                          │
     │                           │                          │
     │  ④ 提交/回滚               │                          │
     │  END_TRANSACTION          │                          │
     │ ─────────────────────────►│                          │
     │                           │  COMMIT → 投递到真正 Topic │
     │                           │  ROLLBACK → 删除 Half     │
     │                           │                          │
     │                           │  ⑤ 如果长时间没收到        │
     │                           │     ④ 的结果, 定时回查:     │
     │                           │ ────────────────────────►│
     │                           │  CHECK_TRANSACTION       │
     │                           │ ◄────────────────────────│
     │                           │  返回 COMMIT/ROLLBACK     │
```

---

## 十、存储设计细节

本章节深入分析 RocketMQ 存储引擎内部的设计细节，包括文件布局、内存映射机制、刷盘策略、消息分发、文件生命周期管理等。

### 10.1 文件目录结构

```
${user.home}/store/                          # storePathRootDir
├── commitlog/                               # CommitLog 文件目录
│   ├── 00000000000000000000                 # 第 1 个文件 (文件名=起始 offset)
│   ├── 00000000001073741824                 # 第 2 个文件 (偏移 1GB)
│   └── ...
├── consumequeue/                            # ConsumeQueue 文件目录
│   └── TopicA/                              # 按 Topic 分目录
│       ├── 0/                               # QueueId = 0
│       │   ├── 00000000000000000000         # ConsumeQueue 文件
│       │   └── ...
│       └── 1/                               # QueueId = 1
│           └── ...
├── index/                                   # IndexFile 文件目录
│   ├── 20240101080000000                    # 文件名=创建时间戳
│   └── ...
├── checkpoint                               # 刷盘检查点
├── abort                                    # 异常退出标记
└── config/                                  # 运行时配置持久化
    ├── topics.json
    ├── consumerOffset.json
    └── ...
```

### 10.2 MappedFile — 内存映射文件

MappedFile 是所有存储文件的底层抽象，基于 `FileChannel.map()` 实现 mmap 内存映射。

```
                         DefaultMappedFile
┌────────────────────────────────────────────────────────────────────┐
│                                                                    │
│  fileFromOffset   文件名 = 全局起始偏移量 (如 00000000001073741824)   │
│  fileSize         文件大小 (CommitLog 默认 1GB)                      │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐   │
│  │               MappedByteBuffer (mmap)                       │   │
│  │                                                             │   │
│  │   FileChannel.map(READ_WRITE, 0, fileSize)                  │   │
│  │                                                             │   │
│  │   ┌──────────┬──────────────────┬──────────┬─────────────┐  │   │
│  │   │ flushed  │    committed     │  wrote   │   空闲区域   │  │   │
│  │   │ Position │    Position      │ Position │             │  │   │
│  │   └──────────┴──────────────────┴──────────┴─────────────┘  │   │
│  │   0                                                 fileSize│   │
│  └─────────────────────────────────────────────────────────────┘   │
│                                                                    │
│  三个关键位置指针 (AtomicIntegerFieldUpdater 原子更新):               │
│  • wrotePosition:     数据已写到的位置                               │
│  • committedPosition: 已提交到 FileChannel 的位置 (TransientStore)   │
│  • flushedPosition:   已刷盘的位置                                   │
│                                                                    │
│  引用计数: hold() / release() 控制并发安全的文件访问                   │
└────────────────────────────────────────────────────────────────────┘
```

**关键配置** (`MessageStoreConfig`):
| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `mappedFileSizeCommitLog` | 1GB (1024×1024×1024) | CommitLog 单文件大小 |
| `mappedFileSizeConsumeQueue` | 300000 × 20B ≈ 5.7MB | ConsumeQueue 单文件大小 |
| `maxHashSlotNum` | 5,000,000 | IndexFile Hash 槽数 |
| `maxIndexNum` | 20,000,000 | IndexFile 最大索引条数 |

### 10.3 MappedFileQueue — 文件队列管理

```
          MappedFileQueue
┌───────────────────────────────────────────────────────────┐
│                                                           │
│  CopyOnWriteArrayList<MappedFile> mappedFiles             │
│                                                           │
│  ┌───────────┐  ┌───────────┐  ┌───────────┐             │
│  │MappedFile │→ │MappedFile │→ │MappedFile │→ ...        │
│  │ offset=0  │  │ offset=1G │  │ offset=2G │             │
│  │ (已满)     │  │ (已满)     │  │ (写入中)   │             │
│  └───────────┘  └───────────┘  └───────────┘             │
│                                                           │
│  flushedWhere:   全局已刷盘位置                             │
│  committedWhere: 全局已提交位置                             │
│                                                           │
│  getLastMappedFile(): 获取最后一个文件 (当前写入)            │
│  getLastMappedFile(0): 如果已满, 自动创建新文件              │
│  findMappedFileByOffset(): 二分查找定位到指定 offset 的文件  │
│                                                           │
│  AllocateMappedFileService: 异步预创建文件 (下一个文件)      │
│  避免写满后同步创建导致的延迟抖动                            │
└───────────────────────────────────────────────────────────┘
```

### 10.4 CommitLog 消息格式

每条消息在 CommitLog 中的存储格式（变长记录）:

```
┌─────────────────────────────────────────────────────────────────────────┐
│                      CommitLog 单条消息格式                              │
├──────────────┬──────────────────────────────────────────────────────────┤
│ 字段          │ 大小                                                     │
├──────────────┼──────────────────────────────────────────────────────────┤
│ TOTALSIZE    │ 4 Bytes    消息总长度                                     │
│ MAGICCODE    │ 4 Bytes    魔数 (0xdaa320a7 正常消息 / 0xcbd43194 文件尾) │
│ BODYCRC      │ 4 Bytes    消息体 CRC32 校验码                            │
│ QUEUEID      │ 4 Bytes    逻辑队列 ID                                   │
│ FLAG         │ 4 Bytes    标志位                                         │
│ QUEUEOFFSET  │ 8 Bytes    逻辑队列偏移量                                 │
│ PHYSICALOFFSET│ 8 Bytes    物理偏移量 (在 CommitLog 中的绝对位置)          │
│ SYSFLAG      │ 4 Bytes    系统标志 (压缩/事务/多Tag等)                   │
│ BORNTIMESTAMP│ 8 Bytes    消息在 Producer 端的创建时间                    │
│ BORNHOST     │ 8/20 Bytes Producer 地址 (IPv4=8B / IPv6=20B)            │
│ STORETIMESTAMP│ 8 Bytes    消息在 Broker 端的存储时间                     │
│ STOREHOST    │ 8/20 Bytes Broker 地址                                   │
│ RECONSUMETIMES│ 4 Bytes   重新消费次数                                   │
│ PreparedTransactionOffset│ 8 Bytes 事务消息偏移量                        │
│ BODY         │ 4+N Bytes  bodyLength(4B) + body(N B)                   │
│ TOPIC        │ 1/2+M Bytes topicLength(1/2B) + topic(M B)             │
│ PROPERTIES   │ 2+P Bytes  propertiesLength(2B) + properties(P B)      │
└──────────────┴──────────────────────────────────────────────────────────┘

V1 版本: Topic 长度用 1 Byte (最大 127 字符)
V2 版本: Topic 长度用 2 Bytes (最大 32767 字符, 自动升级)
```

### 10.5 ConsumeQueue 索引结构

ConsumeQueue 作为 CommitLog 的逻辑索引，每条记录定长 20 Bytes:

```
┌───────────────────────────────────────────────────────────────────┐
│                    ConsumeQueue 文件布局                           │
│                                                                   │
│  路径: consumequeue/{Topic}/{QueueId}/00000000000000000000         │
│  每个文件存储 30 万条记录 (300000 × 20B ≈ 5.7MB)                    │
│                                                                   │
│  单条记录 (20 Bytes):                                              │
│  ┌──────────────────────┬──────────────┬──────────────────────┐   │
│  │ CommitLog Offset     │  Body Size   │  Tag HashCode        │   │
│  │     (8 Bytes)        │  (4 Bytes)   │    (8 Bytes)         │   │
│  └──────────────────────┴──────────────┴──────────────────────┘   │
│                                                                   │
│  CommitLog Offset: 消息在 CommitLog 中的物理偏移量                  │
│  Body Size:        消息体大小 (用于从 CommitLog 读取)               │
│  Tag HashCode:     消息 Tag 的 Hash 值 (Broker 端快速过滤)         │
│                                                                   │
│  消费者根据 ConsumeQueue Offset (逻辑位移) 定位:                    │
│    物理位置 = ConsumeQueue Offset × 20                             │
│  然后取出 CommitLog Offset → 到 CommitLog 中读取完整消息            │
└───────────────────────────────────────────────────────────────────┘
```

### 10.6 IndexFile Hash 索引结构

IndexFile 支持按 Message Key 和时间范围查询消息:

```
┌──────────────────────────────────────────────────────────────────────┐
│                      IndexFile 文件布局                               │
│                                                                      │
│  ┌──────────────────────────────────────────────────────────────┐    │
│  │                  Index Header (40 Bytes)                      │    │
│  │  beginTimestamp(8) | endTimestamp(8) | beginPhyOffset(8)      │    │
│  │  endPhyOffset(8) | hashSlotCount(4) | indexCount(4)          │    │
│  └──────────────────────────────────────────────────────────────┘    │
│  ┌──────────────────────────────────────────────────────────────┐    │
│  │              Hash Slot Table (默认 500 万个槽)                 │    │
│  │                                                              │    │
│  │  每个 Slot 4 Bytes, 存储该 Slot 最新的 Index 序号              │    │
│  │  ┌──────┬──────┬──────┬──────┬──────────────────────────┐    │    │
│  │  │Slot 0│Slot 1│Slot 2│ ...  │  Slot N (N=hashSlotNum-1)│    │    │
│  │  │ 4B   │ 4B   │ 4B   │      │  4B                      │    │    │
│  │  └──────┴──────┴──────┴──────┴──────────────────────────┘    │    │
│  └──────────────────────────────────────────────────────────────┘    │
│  ┌──────────────────────────────────────────────────────────────┐    │
│  │              Index Data (默认 2000 万条)                       │    │
│  │                                                              │    │
│  │  每条 Index 20 Bytes:                                         │    │
│  │  ┌──────────┬──────────────┬──────────┬───────────────┐      │    │
│  │  │Key Hash  │ Phy Offset   │Time Diff │Next Index Pos │      │    │
│  │  │  (4B)    │   (8B)       │  (4B)    │    (4B)       │      │    │
│  │  └──────────┴──────────────┴──────────┴───────────────┘      │    │
│  │                                                              │    │
│  │  Hash 冲突通过 Next Index Pos 形成链表                         │    │
│  └──────────────────────────────────────────────────────────────┘    │
│                                                                      │
│  查询流程:                                                            │
│  1. keyHash = hash(key)                                              │
│  2. slotPos = keyHash % hashSlotNum                                  │
│  3. 从 Slot 取出最新 Index 序号                                       │
│  4. 遍历链表, 匹配 keyHash + 时间范围                                 │
│  5. 返回匹配的 phyOffset 列表                                        │
└──────────────────────────────────────────────────────────────────────┘
```

### 10.7 刷盘机制

```
                              写入路径
                                │
              ┌─────────────────┼─────────────────────┐
              │                 │                     │
              ▼                 ▼                     ▼
  ┌────── 普通模式 ──────┐  ┌── TransientStorePool 模式 ──┐
  │                      │  │                             │
  │  Producer            │  │  Producer                   │
  │    │                 │  │    │                        │
  │    ▼                 │  │    ▼                        │
  │  MappedByteBuffer    │  │  WriteBuffer (堆外直接内存)  │
  │  (mmap 页缓存)       │  │  (mlock 锁定, 不被换出)      │
  │    │                 │  │    │                        │
  │    │  flush()        │  │    │  commit()              │
  │    │  (刷页缓存到磁盘) │  │    ▼                        │
  │    ▼                 │  │  FileChannel                │
  │  磁盘                │  │    │                        │
  │                      │  │    │  flush()               │
  │                      │  │    ▼                        │
  │                      │  │  磁盘                       │
  └──────────────────────┘  └─────────────────────────────┘

  TransientStorePool 模式:
  - 预分配 N 个 (默认 5) 与 CommitLog 同大小的 DirectByteBuffer
  - 使用 mlock 锁定内存, 避免被 OS 换出到 swap
  - 写入先到 WriteBuffer → commit 到 FileChannel → flush 到磁盘
  - 好处: 读写分离, mmap 只用于读, 避免写入阻塞读取的页缓存抖动
```

**两种刷盘策略对比**:

```
┌─────────────────────────────────────────────────────────────────────┐
│                                                                     │
│  SYNC_FLUSH (同步刷盘)                                               │
│  ┌─────────────────────────────────────────────────────────────┐    │
│  │ GroupCommitService                                           │    │
│  │                                                             │    │
│  │ • 生产者线程提交 GroupCommitRequest (含期望刷盘 offset)       │    │
│  │ • 刷盘线程批量处理: requestsWrite / requestsRead 双缓冲交换  │    │
│  │ • 每次刷盘后唤醒所有已满足条件的等待线程                      │    │
│  │ • 超时时间: syncFlushTimeout (默认 5s)                       │    │
│  │ • 可靠性最高, 性能较低                                       │    │
│  └─────────────────────────────────────────────────────────────┘    │
│                                                                     │
│  ASYNC_FLUSH (异步刷盘)                                              │
│  ┌─────────────────────────────────────────────────────────────┐    │
│  │ FlushRealTimeService                                        │    │
│  │                                                             │    │
│  │ • 后台线程定时刷盘, 间隔: flushIntervalCommitLog (默认 500ms) │    │
│  │ • 脏页阈值: flushCommitLogLeastPages (默认 4 页 = 16KB)      │    │
│  │ • 最长不刷盘间隔: flushCommitLogThoroughInterval (默认 10s)   │    │
│  │ • 写入完成即返回, 不等待刷盘, 性能最高                        │    │
│  └─────────────────────────────────────────────────────────────┘    │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### 10.8 ReputMessageService — 消息分发

```
┌──────────────────────────────────────────────────────────────────┐
│                   ReputMessageService                             │
│                                                                  │
│  后台线程, 每 1ms 检查一次 CommitLog 是否有新消息                   │
│                                                                  │
│  reputFromOffset ────────────────────► CommitLog.maxOffset        │
│  (已分发位置)                           (已写入位置)                │
│        │                                                         │
│        │  持续追赶                                                 │
│        ▼                                                         │
│  ┌──────────────────────────────────────┐                        │
│  │ 1. commitLog.getData(reputFromOffset) │                        │
│  │    从 CommitLog 读取新写入的消息        │                        │
│  │                                       │                        │
│  │ 2. checkMessageAndReturnSize()        │                        │
│  │    解析消息, 构造 DispatchRequest      │                        │
│  │    (包含 topic, queueId, offset,       │                        │
│  │     tagsCode, keys, commitLogOffset)  │                        │
│  │                                       │                        │
│  │ 3. doDispatch(dispatchRequest)         │                        │
│  │    分发到各个 Dispatcher:              │                        │
│  │    ┌─────────────────────────────┐    │                        │
│  │    │ CommitLogDispatcherBuild-   │    │                        │
│  │    │   ConsumeQueue              │────┼──► ConsumeQueue        │
│  │    ├─────────────────────────────┤    │                        │
│  │    │ CommitLogDispatcherBuild-   │    │                        │
│  │    │   Index                     │────┼──► IndexFile           │
│  │    ├─────────────────────────────┤    │                        │
│  │    │ CommitLogDispatcherCalc-    │    │                        │
│  │    │   BitMap (可选, SQL过滤)     │────┼──► ConsumeQueueExt     │
│  │    └─────────────────────────────┘    │                        │
│  │                                       │                        │
│  │ 4. notifyMessageArriveIfNecessary()   │                        │
│  │    唤醒长轮询中等待的 Consumer 请求     │                        │
│  └──────────────────────────────────────┘                        │
│                                                                  │
│  ConcurrentReputMessageService: 并发版本, 使用线程池并行分发       │
└──────────────────────────────────────────────────────────────────┘
```

### 10.9 文件生命周期管理

```
┌──────────────────────────────────────────────────────────────────────┐
│                      文件清理机制                                     │
│                                                                      │
│  CleanCommitLogService (每 10s 运行一次)                              │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │ 触发条件 (满足任一即触发):                                       │  │
│  │ • 到达删除时间点 (deleteWhen, 默认凌晨 4 点)                     │  │
│  │ • 磁盘使用率 > diskMaxUsedSpaceRatio (默认 75%)                  │  │
│  │ • 磁盘使用率 > diskSpaceCleanForciblyRatio (默认 85%, 强制删除)  │  │
│  │ • 手动触发                                                      │  │
│  │                                                                 │  │
│  │ 删除规则:                                                        │  │
│  │ • 文件最后修改时间 > fileReservedTime (默认 72 小时)              │  │
│  │ • 每次最多删除 deleteFileBatchMax (默认 10) 个文件                │  │
│  │ • 间隔 deleteCommitLogFilesInterval (默认 100ms) 删除下一个       │  │
│  └────────────────────────────────────────────────────────────────┘  │
│                                                                      │
│  CleanConsumeQueueService (跟随 CommitLog 清理)                      │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │ • 清理 ConsumeQueue 中指向已删除 CommitLog 区域的过期记录       │  │
│  │ • 同时清理对应的 IndexFile                                      │  │
│  └────────────────────────────────────────────────────────────────┘  │
│                                                                      │
│  文件预热 (warmMapedFileEnable):                                      │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │ • 新创建的 CommitLog 文件, 预写每页的第一个字节                  │  │
│  │ • 触发 OS 的页面预分配, 避免首次写入的 Page Fault 延迟            │  │
│  │ • 使用 madvise(MADV_WILLNEED) 提示 OS 预读                     │  │
│  │ • 使用 mlock 锁定内存页 (可选)                                   │  │
│  └────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────┘
```

### 10.10 写入并发控制

```
┌──────────────────────────────────────────────────────────────────────┐
│                       两级锁机制                                      │
│                                                                      │
│  第一级: topicQueueLock (按 Topic+QueueId 分段锁)                     │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │ • ConcurrentHashMap<topicQueueKey, Lock>                       │  │
│  │ • 保证同一个 Queue 内的消息 Offset 顺序分配                     │  │
│  │ • 不同 Queue 之间互不阻塞                                       │  │
│  └────────────────────────────────────────────────────────────────┘  │
│                                                                      │
│  第二级: putMessageLock (全局写锁)                                    │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │ • 可选 SpinLock 或 ReentrantLock (useReentrantLockWhenPut-)    │  │
│  │   Message, 默认 ReentrantLock)                                 │  │
│  │ • 保护 MappedFile.appendMessage() 的原子性                     │  │
│  │ • SpinLock 适合写入竞争不激烈场景, 延迟更低                     │  │
│  │ • ReentrantLock 适合高并发场景, 避免 CPU 空转                   │  │
│  └────────────────────────────────────────────────────────────────┘  │
│                                                                      │
│  写入过程:                                                            │
│  ┌────────┐   ┌────────────────┐   ┌──────────────────────────────┐ │
│  │ 1. 加   │→ │ 2. 分配 Queue   │→ │ 3. 加 putMessageLock         │ │
│  │ topic-  │  │    Offset       │  │    追加消息到 MappedFile      │ │
│  │ Queue-  │  │                 │  │    释放 putMessageLock        │ │
│  │ Lock    │  │                 │  │                              │ │
│  └────────┘  └────────────────┘   └──────────────────────────────┘ │
│                                                                      │
│  写入编码: PutMessageThreadLocal (每线程独立的 Encoder Buffer)        │
│  避免线程间共享编码缓冲区, 减少锁竞争                                  │
└──────────────────────────────────────────────────────────────────────┘
```

### 10.11 关键性能优化总结

| 优化手段 | 实现 | 效果 |
|---------|------|------|
| 顺序写 | 所有 Topic 消息混合追加到 CommitLog | 将随机写转化为顺序写, 接近磁盘极限带宽 |
| mmap 零拷贝 | MappedByteBuffer (内存映射) | 减少用户态/内核态数据拷贝 |
| 文件预分配 | AllocateMappedFileService 异步创建下一个文件 | 避免写满时同步创建文件的延迟 |
| 文件预热 | warmMappedFile: 预写每页 + madvise + mlock | 避免首次写入的 Page Fault |
| TransientStorePool | 堆外内存池 + mlock | 读写分离, 避免页缓存抖动 |
| ThreadLocal 编码 | PutMessageThreadLocal | 避免编码缓冲区的线程竞争 |
| 分段锁 | topicQueueLock 按 Queue 粒度 | 不同 Queue 写入互不阻塞 |
| 异步分发 | ReputMessageService 后台线程 | 写入路径不等待索引构建 |
| 批量刷盘 | 异步模式按页/时间阈值批量刷 | 减少 fsync 调用次数 |
| GroupCommit | 同步模式多请求合并刷盘 | 批量 fsync, 降低同步刷盘开销 |

---

## 十一、关键设计总结

| 设计点 | 方案 | 优势 |
|--------|------|------|
| 消息存储 | CommitLog 顺序写 + ConsumeQueue 逻辑索引 | 写入高吞吐，读写分离 |
| 文件映射 | mmap (MappedByteBuffer) | 零拷贝，减少用户态/内核态切换 |
| 通信框架 | Netty 自定义协议 | 高性能 NIO 通信 |
| 注册中心 | NameServer (无状态) | 部署简单，无强一致性依赖 |
| 消费模式 | Pull + 长轮询 | 兼顾实时性和消费端流控 |
| 高可用 | Master-Slave + Controller 自动切换 | 可靠性 + 可用性兼顾 |
| 刷盘策略 | 同步/异步可配 | 性能和可靠性可调 |
| 事务消息 | 两阶段提交 + 回查 | 分布式事务最终一致性 |
| 消息过滤 | Tag (Broker 端) + SQL92 (Broker 端) | 减少无效消息传输 |
| 负载均衡 | 客户端 Rebalance (Pull/Push) / 服务端 (Pop) | 灵活的消费策略 |
