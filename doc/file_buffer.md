# file_buffer（buffer service）设计文档

## 1. 模块定位

`file_buffer`是文件写入与拉取缓存层：

- 以`Chunk`为单位下载与缓存。
- 一个`buffer`表示一个文件对应的Chunk序列与写入进度。
- 支持文件级断点续传（Chunk粒度），不做Chunk内断点。
- 同时管理目录缓存（DirObject展开结果缓存）。

## 2. 数据模型

### 2.1 `buffer_session`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `buffer_id` | TEXT | PK | 缓冲会话ID |
| `path` | TEXT | NOT NULL | 对应文件路径 |
| `session_id` | TEXT | NOT NULL | 调用会话 |
| `state` | INTEGER | NOT NULL | 1=Open,2=Closed,3=Committing,4=Done,5=Failed |
| `expected_size` | INTEGER | NULL | 预期文件大小 |
| `received_size` | INTEGER | NOT NULL DEFAULT 0 | 已接收字节 |
| `obj_id_expected` | TEXT | NULL | 完成后校验ObjId |

### 2.2 `buffer_chunk_item`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `buffer_id` | TEXT | NOT NULL | 会话ID |
| `chunk_index` | INTEGER | NOT NULL | 顺序索引 |
| `chunk_id` | TEXT | NOT NULL | ChunkId |
| `offset` | INTEGER | NOT NULL | 在文件中的起始偏移 |
| `length` | INTEGER | NOT NULL | 长度 |
| `state` | INTEGER | NOT NULL | 1=Missing,2=Pulling,3=Ready,4=Failed |
| `source_node` | TEXT | NULL | 来源节点 |

约束：主键`(buffer_id, chunk_index)`，唯一`(buffer_id, chunk_id, offset)`。

## 3. 接口

```rust
#[async_trait]
pub trait FileBufferService {
    async fn open_buffer(&self, req: OpenBufferReq) -> Result<BufferHandle>;
    async fn append_data(&self, req: AppendDataReq) -> Result<()>; // 即发即写
    async fn close_buffer(&self, req: CloseBufferReq) -> Result<()>;

    async fn plan_pull_chunks(&self, req: PlanPullReq) -> Result<PullPlan>;
    async fn pull_chunk_if_missing(&self, req: PullChunkReq) -> Result<PullChunkResp>;
    async fn verify_file_obj_id(&self, req: VerifyObjReq) -> Result<VerifyResp>;

    async fn cache_dir_object(&self, req: CacheDirReq) -> Result<()>;
    async fn list_cached_dir(&self, req: ListCachedDirReq) -> Result<ListCachedDirResp>;
}
```

## 4. 关键语义

- 文件可能是：
  - 单Chunk；
  - ChunkList；
  - 极短数据直接内嵌在`content`字段。
- 本地已有Chunk不重复下载：先查`named_store.chunk_record(state=Complete)`。
- 仅`pull`模式，无`push`上传模式。
- 所有Chunk就绪后计算文件`ObjId`并校验。

## 5. 状态机

```mermaid
stateDiagram-v2
    [*] --> Open
    Open --> Pulling : plan/pull start
    Pulling --> Verifying : all chunk ready
    Verifying --> Done : obj_id ok
    Verifying --> Failed : obj_id mismatch
    Open --> Closed : close_buffer
    Closed --> Committing : handed to NamedDataMgr
    Committing --> Done : commit success
    Committing --> Failed : commit fail
```

## 6. 拉取流程图

```mermaid
flowchart TD
    A[收到pull文件请求] --> B[解析对象内容结构]
    B --> C{chunk是否本地已存在?}
    C -- 是 --> D[标记Ready]
    C -- 否 --> E[发起pull_chunk]
    E --> F[写入named_store/store_layout]
    F --> G[标记Ready]
    D --> H{全部Ready?}
    G --> H
    H -- 否 --> C
    H -- 是 --> I[计算并校验文件ObjId]
    I --> J[完成]
```

## 7. 一致性与恢复

- `buffer_session.state`采用半完成标记，崩溃后继续拉取未完成Chunk。
- `Pulling`中断恢复时按`buffer_chunk_item.state != Ready`重试。
- 失败对象不直接暴露给`Committed`路径；只在校验通过后交给`NamedDataMgr`提交。
- 目录缓存也带版本戳，避免陈旧目录覆盖新绑定。

## 8. 跨模块一致性协同

- 与`fs-meta-db`：只有持有有效写租约的`buffer_session`可append/close。
- 与`named_store`：Chunk写入完成后才标记`buffer_chunk_item=Ready`。
- 与`store_layout`：若`.tmp`存在但未finalize，恢复任务优先收敛该Chunk状态。
- 与`NamedDataMgr`：`commit_file`成功前，`buffer_session`不得转`Done`。

## 9. 网络发送策略

- 上传/下载都采用流式管线：可写即发。
- 对连续大Chunk采用分散并发窗口，限制瞬时并发字节。
- `append`支持多次调用，服务端按`buffer_id+seq`顺序合并。
