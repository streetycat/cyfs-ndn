# file_buffer（buffer service）模块设计

## 1. 模块定位

`file_buffer` 负责文件/目录的工作态缓存与分块拉取编排，不负责 path 元数据绑定。

- 以 `Chunk` 为最小下载/续传单位。
- 文件断点续传按 `Chunk` 粒度，不做单 Chunk 内断点续传。
- 本地已有 Chunk 不重复下载。
- 仅支持 `pull` 模式，无 `push` 上传通道。
- 全部 Chunk 拉取完成后计算文件 `ObjId` 校验。
- 兼容三种内容形态：单 Chunk、ChunkList、内嵌短内容（`content` 字段）。
- 同时提供目录缓存（目录对象与子项索引缓存）。

## 2. 数据模型

### 2.1 `buffer_session`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `session_id` | TEXT | PK | 缓冲会话 ID |
| `target_obj_id` | TEXT | NOT NULL | 目标文件/目录对象 |
| `target_path` | TEXT | NULL | 可选路径上下文 |
| `kind` | INTEGER | NOT NULL | 1=file,2=dir |
| `state` | INTEGER | NOT NULL | 1=init,2=pulling,3=verifying,4=ready,5=failed |
| `op_id` | TEXT | NOT NULL | 关联全局操作 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

约束：`CHECK(kind IN (1,2))`，`CHECK(state IN (1,2,3,4,5))`。

### 2.2 `buffer_chunk_item`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `session_id` | TEXT | NOT NULL | 所属会话 |
| `chunk_id` | TEXT | NOT NULL | ChunkId |
| `ordinal` | INTEGER | NOT NULL | 在文件中的顺序 |
| `size` | INTEGER | NOT NULL | chunk 大小 |
| `state` | INTEGER | NOT NULL | 1=pending,2=fetching,3=done,4=failed |
| `source_hint` | TEXT | NULL | 拉取源节点提示 |
| `retry_count` | INTEGER | NOT NULL | 重试次数 |

约束：
- `PRIMARY KEY(session_id, chunk_id)`
- `CHECK(size >= 0)`
- `CHECK(state IN (1,2,3,4))`
- `INDEX(session_id, ordinal)` 用于顺序重建

### 2.3 `dir_cache_item`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `dir_obj_id` | TEXT | NOT NULL | 目录对象 |
| `name` | TEXT | NOT NULL | 子项名 |
| `child_obj_id` | TEXT | NOT NULL | 子对象 |
| `child_kind` | INTEGER | NOT NULL | 1=file,2=dir |
| `etag` | TEXT | NULL | 远端版本标识 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

约束：`PRIMARY KEY(dir_obj_id, name)`。

### 2.4 `buffer_journal`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `op_id` | TEXT | PK | 操作幂等键 |
| `session_id` | TEXT | NOT NULL | 对应会话 |
| `phase` | INTEGER | NOT NULL | 1=prepared,2=pulling,3=verified,4=done,5=aborted |
| `payload_json` | TEXT | NOT NULL | 断点恢复信息 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

## 3. 接口设计

```rust
#[async_trait]
pub trait BufferService {
    // 创建拉取会话并解析内容形态（inline/chunk/chunklist）
    async fn open_pull_session(&self, req: OpenPullSession) -> Result<PullSession>; 

    // 拉取下一批缺失 chunk（已存在的自动跳过）
    async fn pull_missing_chunks(&self, req: PullChunksRequest) -> Result<PullProgress>;

    // 结束并校验 ObjId
    async fn finalize_file(&self, session_id: &str) -> Result<FinalizeResult>;

    // 目录缓存
    async fn cache_dir_object(&self, req: CacheDirRequest) -> Result<()>;
    async fn list_cached_dir(&self, req: ListCachedDirRequest) -> Result<Vec<CachedEntry>>;

    // 恢复
    async fn resume_incomplete_sessions(&self, limit: u32) -> Result<Vec<ResumeTask>>;
}
```

高频复合接口：
- `pull_missing_chunks` 内部复合 `检查本地存在 + 批量状态更新 + 并发拉取 + 批量写回`。

## 4. 关键流程

### 4.1 文件拉取流程

```mermaid
flowchart TD
    A[open_pull_session] --> B{内容形态}
    B -->|inline| C[直接写入临时文件]
    B -->|single chunk| D[检查本地chunk是否已存在]
    B -->|chunklist| E[生成 chunk 计划]
    D --> F[缺失则拉取]
    E --> F
    F --> G[全部chunk完成]
    C --> H[计算 ObjId]
    G --> H
    H --> I{校验通过?}
    I -->|是| J[state=ready]
    I -->|否| K[state=failed 记录可重试]
```

### 4.2 Chunk 状态机

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> fetching
    fetching --> done
    fetching --> failed
    failed --> fetching: retry
```

## 5. 传输策略

- 网络侧不做大内存聚合，能发送即发送。
- 对多次 `append` 的大数据，采用“分片提交、接收端重组”，避免瞬时拥塞。
- 每个 chunk 拉取可多源竞速，但同一 chunk 只保留首个成功结果。

## 6. 一致性与恢复

- 任一会话进入 `verifying` 前，所有 `buffer_chunk_item.state` 必须为 `done`。
- 异常退出后，依据 `buffer_journal.phase` 恢复：
  - `prepared/pulling`：继续拉取；
  - `verified`：重做提交到 named_store；
  - `aborted`：清理临时态。
- 不残留半对象：`finalize_file` 失败时仅保留可恢复日志，不发布到 path。

## 7. 测试设计

- 故障注入点：`chunk_download_done_before_state_update`、`verify_pass_before_commit`。
- 场景覆盖：
  - 进程在最后一个 chunk 完成后崩溃；
  - 校验成功但提交前崩溃；
  - GC 与会话恢复并发。
