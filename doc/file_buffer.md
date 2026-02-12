# file_buffer 设计文档

## 1. 模块定位

`file_buffer` 是工作态缓冲层，以 `Chunk` 为最小缓存单位，承接 `create_file/append/close/cacl` 流程。

1. 一个 buffer 对应一个文件写会话，内部维护 chunk 列表。
2. 本地已有 chunk 不重复缓存（按 ChunkId 去重）。
3. 全部 chunk 就绪后可计算文件 `ObjId` 并校验。
4. 支持三类文件内容表示：单 chunk、chunk list、内联短内容。
5. 同时提供目录缓存（目录项增删改工作态）。

---

## 2. 数据结构

### 2.1 `buffer_session`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `buffer_id` | TEXT | PK | buffer 会话 ID |
| `ndm_id` | TEXT | NOT NULL | 命名空间 |
| `path_norm` | TEXT | NOT NULL | 对应路径 |
| `session_id` | TEXT | NOT NULL | 写会话 |
| `state` | INTEGER | NOT NULL CHECK IN (0,1,2,3,4) | 0=open,1=flushing,2=closed,3=calculating,4=committed |
| `expect_size` | INTEGER | NULL | 期望大小 |
| `written_size` | INTEGER | NOT NULL DEFAULT 0 | 已写入字节 |
| `content_mode` | INTEGER | NOT NULL CHECK IN (1,2,3) | 1=inline,2=single_chunk,3=chunk_list |
| `lease_fence` | INTEGER | NOT NULL | 对应 path 写栅栏 |
| `created_at` | INTEGER | NOT NULL | 创建时间 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

约束：`UNIQUE(ndm_id, path_norm, session_id)`。

### 2.2 `buffer_chunk`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `buffer_id` | TEXT | PK(part) | 会话 |
| `chunk_index` | INTEGER | PK(part) | 顺序 |
| `chunk_id` | TEXT | NOT NULL | 内容块 ID |
| `offset` | INTEGER | NOT NULL | 文件偏移 |
| `len` | INTEGER | NOT NULL | 长度 |
| `source` | INTEGER | NOT NULL CHECK IN (1,2,3) | 1=uploaded,2=local_exists,3=pulled |
| `state` | INTEGER | NOT NULL CHECK IN (0,1,2) | 0=pending,1=ready,2=verified |

索引：`idx_buffer_chunk_chunkid(chunk_id)`。

### 2.3 `dir_buffer_item`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `buffer_id` | TEXT | PK(part) | 目录会话 |
| `name` | TEXT | PK(part) | 子项名 |
| `obj_id` | TEXT | NOT NULL | 子对象 |
| `entry_type` | INTEGER | NOT NULL | file/dir |
| `op` | INTEGER | NOT NULL CHECK IN (1,2,3) | 1=add,2=update,3=remove |
| `meta_blob` | BLOB | NULL | 子项元数据 |

### 2.4 `buffer_op`（恢复日志）

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `op_id` | TEXT | PK | 操作 ID |
| `buffer_id` | TEXT | NOT NULL | 所属会话 |
| `phase` | INTEGER | NOT NULL CHECK IN (0,1,2,3,4) | 0=prepared,1=data_written,2=closed,3=calculated,4=done |
| `payload` | BLOB | NOT NULL | 参数 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

---

## 3. Rust 接口

```rust
pub trait FileBufferService: Send + Sync {
    async fn create_file_buffer(&self, req: CreateFileBufferReq) -> Result<FileBufferHandle>;

    // 高频复合：append + chunk rolling + 去重命中
    async fn append_data(&self, req: AppendDataReq) -> Result<AppendDataResp>;

    async fn flush_buffer(&self, handle: &FileBufferHandle) -> Result<()>;
    async fn close_buffer(&self, handle: FileBufferHandle) -> Result<CloseBufferResp>;

    // 对象化：生成 file object 和 chunklist（必要时 inline）
    async fn calculate_file_object(&self, req: CalculateFileReq) -> Result<CalculateFileResp>;

    async fn create_dir_buffer(&self, req: CreateDirBufferReq) -> Result<DirBufferHandle>;
    async fn apply_dir_item(&self, req: ApplyDirItemReq) -> Result<()>;
    async fn calculate_dir_object(&self, req: CalculateDirReq) -> Result<CalculateDirResp>;

    async fn recover_incomplete_buffers(&self, limit: u32) -> Result<Vec<BufferRecoverTask>>;
}
```

---

## 4. 关键流程

### 4.1 文件写入到对象化

```mermaid
flowchart TD
    A[create_file_buffer] --> B[state=open]
    B --> C[append_data 多次]
    C --> D{块达到阈值?}
    D -- 是 --> E[计算 ChunkId]
    E --> F{本地已存在?}
    F -- 是 --> G[source=local_exists]
    F -- 否 --> H[写 store_layout]
    G --> I[登记 buffer_chunk ready]
    H --> I
    D -- 否 --> C
    I --> J[close_buffer]
    J --> K[calculate_file_object]
    K --> L[生成 ObjId 并校验]
```

### 4.2 内容模式决策

```mermaid
flowchart TD
    A[calculate_file_object] --> B{written_size <= inline_limit?}
    B -- 是 --> C[content_mode=inline]
    B -- 否 --> D{chunk_count == 1?}
    D -- 是 --> E[content_mode=single_chunk]
    D -- 否 --> F[content_mode=chunk_list]
```

### 4.3 目录缓存流程

```mermaid
flowchart TD
    A[create_dir_buffer] --> B[apply_dir_item add/update/remove]
    B --> C[close]
    C --> D[calculate_dir_object]
    D --> E[输出 DirObjectId]
```

---

## 5. 一致性与恢复

1. `buffer_op.phase` 驱动崩溃恢复：
   - `prepared/data_written`：可继续 append 或回滚。
   - `closed/calculated`：只允许恢复提交，不允许再写。
2. `close_buffer` 后立即冻结写入口，确保对象化输入稳定。
3. 任何阶段失败都不改 path committed 指针，保证读旧版本。
4. 长时间未续租会话自动中止，清理未提交 buffer 资源。

---

## 6. 并发与冲突

1. 同 path 仅一个 `buffer_session`（依赖 fs-meta-db lease）。
2. 同 `ChunkId` 去重写由 `store_layout` singleflight 保证。
3. 后到流程检测 `lease_fence` 不一致则拒绝，避免覆盖。

---

## 7. 测试设计

1. 故障注入：`after_append_before_chunk_commit`, `after_close_before_calculate`。
2. 覆盖：inline/single/chunk_list 三模式。
3. 目录缓存测试：批量 add/remove 与顺序稳定性。
4. 崩溃恢复测试：进程中断后恢复 `calculate_file_object` 幂等。

---

## 8. 向后兼容

1. `content_mode` 可增新模式（例如压缩流）。
2. `meta_blob/payload` 版本化编码。
3. 接口参数采用结构体扩展，避免破坏签名。
