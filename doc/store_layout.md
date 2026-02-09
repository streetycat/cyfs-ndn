# store_layout（placement）模块设计

## 1. 模块定位

`store_layout` 负责对象/块内容实体的物理放置与读写入口。

- 以 `ChunkId/ObjId` 计算物理位置（store target）。
- 支持多介质扩展（v1 本地磁盘，后续分布式节点）。
- 写入文件流程：`{ChunkId}.tmp -> fsync(可选) -> rename {ChunkId}.final`。
- 提供 `ChunkId` 级 `Reader/Writer` 接口。
- 同一 `ChunkId` 并发写仅允许一个生效，其它写等待结果（singleflight）。
- 从不同节点 `pull` 到同一 `ChunkId` 视为同一内容。

## 2. 数据与配置模型

### 2.1 `layout_epoch`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `epoch` | INTEGER | PK | 布局版本 |
| `selector` | TEXT | NOT NULL | 选择器配置快照 |
| `created_at` | INTEGER | NOT NULL | 生效时间 |
| `is_current` | INTEGER | NOT NULL | 0/1 当前版本标志 |

约束：`CHECK(is_current IN (0,1))`，且最多一个 `is_current=1`。

### 2.2 `store_target`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `store_id` | TEXT | PK | 目标存储单元 ID |
| `backend_kind` | INTEGER | NOT NULL | 1=local_fs,2=remote_node |
| `root_path` | TEXT | NOT NULL | 本地根目录或远端地址 |
| `capacity` | INTEGER | NOT NULL | 总容量 |
| `status` | INTEGER | NOT NULL | 1=up,2=degraded,3=down |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

### 2.3 `chunk_write_fence`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `chunk_id` | TEXT | PK | ChunkId |
| `fence_token` | TEXT | NOT NULL | 写栅栏令牌 |
| `owner` | TEXT | NOT NULL | 操作/会话 ID |
| `expire_at` | INTEGER | NOT NULL | 过期时间 |

说明：用于跨进程恢复时判断“谁是有效写者”。

## 3. 接口设计

```rust
#[async_trait]
pub trait StoreLayout {
    async fn locate_for_write(&self, key: &ContentKey) -> Result<WritePlacement>;
    async fn locate_for_read(&self, key: &ContentKey) -> Result<Vec<ReadPlacement>>; // current, -1, -2

    async fn open_chunk_writer(&self, req: OpenChunkWriter) -> Result<ChunkWriterHandle>;
    async fn commit_chunk_writer(&self, handle: ChunkWriterHandle) -> Result<ChunkCommitResult>;
    async fn abort_chunk_writer(&self, handle: ChunkWriterHandle) -> Result<()>;

    async fn open_chunk_reader(&self, req: OpenChunkReader) -> Result<ChunkReaderHandle>;
}
```

高频复合接口：
- `open_chunk_writer` 内部复合 `placement 计算 + singleflight + fence 记录 + tmp 文件创建`。

## 4. 写流程与并发控制

```mermaid
flowchart TD
    A[请求写 ChunkId] --> B[尝试获取 singleflight 锁]
    B -->|已存在写者| C[等待现有写者结果]
    B -->|成功成为主写者| D[创建 ChunkId.tmp]
    D --> E[写入数据并校验sha256]
    E --> F[rename tmp -> final]
    F --> G[返回完成，唤醒等待者]
    E --> X[失败: 删除tmp并返回错误]
```

并发规则：
- 同一 `ChunkId` 的并发写只允许一个主写者。
- 等待者共享主写者结果；若主写失败，等待者可重试竞争。

## 5. 读流程（layout 回退）

```mermaid
flowchart TD
    A[open_chunk_reader] --> B[按 current epoch 定位]
    B --> C{命中?}
    C -->|是| D[返回 reader]
    C -->|否| E[回退 epoch-1]
    E --> F{命中?}
    F -->|是| D
    F -->|否| G[回退 epoch-2]
    G --> H{命中?}
    H -->|是| D
    H -->|否| I[NOT_FOUND]
```

## 6. 崩溃恢复

- 启动扫描 `*.tmp`：
  - 若存在对应 `fence_token` 且写操作未完成，按 journal 恢复或删除；
  - 若无有效 fence，直接清理 tmp。
- `*.final` 视为已提交实体，交由 `named_store` 校验索引一致性。

## 7. 可扩展后端约定

- 本地磁盘后端必须实现原子 rename。
- 远端节点后端需要提供“临时对象提交协议”（语义等价 `.tmp/.final`）。
- 统一错误码：`TARGET_UNAVAILABLE`、`WRITE_CONFLICT`、`DATA_CORRUPTED`、`NOT_FOUND`。
