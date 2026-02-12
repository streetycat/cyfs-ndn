# NdnService 设计文档

## 1. 模块目标

`NdnService` 提供 NDN 服务端能力，配合 `NdnClient` 完成跨端读写。

1. 读请求：直接转调本地 `NamedDataMgr`。
2. 写请求：采用 pull-only 方案（服务端反连客户端拉取数据）。
3. 文件断点续传以 `Chunk` 为单位；暂不做 chunk 内断点。
4. 本地已有 chunk 不重复下载。

---

## 2. 运行组件

| 组件 | 职责 |
|---|---|
| `HttpHandler` | 解析请求，转换为内部命令 |
| `AuthGateway` | 权限校验（委托 NdnRouter） |
| `ReadProxy` | 读取命令转发到 NamedDataMgr |
| `PullWriteEngine` | 处理反向拉取写流程 |
| `TransferTracker` | 跟踪任务进度/重试/幂等 |

---

## 3. 接口定义（内部）

```rust
pub trait NdnServiceApi: Send + Sync {
    async fn handle_read(&self, req: ReadReq) -> Result<ReadResp>;
    async fn handle_stat(&self, req: StatReq) -> Result<StatResp>;

    // 写入口：创建 pull 任务，不直接接收 push body
    async fn create_pull_write_task(&self, req: PullWriteReq) -> Result<PullWriteTicket>;
    async fn query_pull_write_task(&self, ticket: &str) -> Result<PullWriteStatus>;

    async fn cancel_task(&self, ticket: &str) -> Result<()>;
}
```

`PullWriteReq` 关键字段：

1. `source_client_url`：服务端反连地址。
2. `target_path/target_obj`：写入目标。
3. `resume_from_chunks`：已完成 chunk 列表。

---

## 4. 关键流程图

### 4.1 读请求流程

```mermaid
flowchart TD
    A[HTTP Read Request] --> B[鉴权]
    B --> C[调用 NamedDataMgr open_reader/get_object/stat]
    C --> D[流式返回]
```

### 4.2 写请求 pull-only 流程

```mermaid
flowchart TD
    A[客户端发起写请求] --> B[NdnService 创建 ticket]
    B --> C[反连客户端并按 chunk 拉取]
    C --> D{chunk 本地已存在?}
    D -- 是 --> E[跳过下载]
    D -- 否 --> F[下载 chunk 并校验]
    E --> G[下一个 chunk]
    F --> G
    G --> H[全部完成后调用 NamedDataMgr 提交对象]
    H --> I[ticket=done]
```

### 4.3 Chunk 级续传

```mermaid
flowchart TD
    A[任务中断] --> B[持久化已完成 chunk 列表]
    B --> C[重启后恢复任务]
    C --> D[跳过已完成 chunk]
    D --> E[继续拉取剩余 chunk]
```

---

## 5. 状态机

```mermaid
stateDiagram-v2
    [*] --> prepared
    prepared --> pulling
    pulling --> assembling
    assembling --> committing
    committing --> done
    pulling --> failed
    assembling --> failed
    committing --> failed
    failed --> pulling: retry
```

---

## 6. 一致性与恢复

1. `TransferTracker` 持久化任务状态，支持服务重启恢复。
2. 每个 ticket 绑定幂等 `request_id`，重复请求返回同一任务。
3. `committing` 阶段使用 `NamedDataMgr` 事务化提交，避免半提交路径状态。
4. 失败任务支持后台重试，超过阈值转人工/上层处理。

---

## 7. 与 NamedDataMgr 协同约束

1. `open_reader` 与 `list/stat` 语义完全复用本地定义。
2. 写入阶段遵守 `path lease`，若冲突返回 `PATH_BUSY`。
3. 对本地已存在 chunk 的跳过逻辑必须以 `ChunkId` 校验一致，不可仅按长度判断。

---

## 8. 测试设计

1. 反向连接失败与重试退避测试。
2. chunk 级断点续传正确性测试。
3. 同一路径并发写冲突测试（一个成功，其余冲突失败）。
4. 服务重启后 ticket 恢复测试。
