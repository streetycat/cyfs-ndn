# named_store 模块设计

## 1. 模块定位

`named_store` 管理 `NamedObject`、`Chunk`、`Link` 的存储实体信息与索引。

- `Chunk` 实体落盘（由 `store_layout` 提供物理路径/读写器）。
- `NamedObject`、`Link` 存数据库（v1 SQLite，可替换分布式后端）。
- 维护对象与实体状态，支撑查询、校验、回收。
- 接口与实现分离，支持后续迁移。

## 2. 数据模型

### 2.1 `named_object`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `obj_id` | TEXT | PK | 对象 ID |
| `obj_type` | INTEGER | NOT NULL | 对象类型 |
| `raw` | BLOB | NOT NULL | 编码后的对象体 |
| `state` | INTEGER | NOT NULL | 1=present,2=staging,3=deleted |
| `created_at` | INTEGER | NOT NULL | 创建时间 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

约束：`CHECK(state IN (1,2,3))`。

### 2.2 `chunk_index`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `chunk_id` | TEXT | PK | ChunkId |
| `state` | INTEGER | NOT NULL | 1=absent,2=writing,3=complete,4=deleting |
| `size` | INTEGER | NOT NULL | 字节数 |
| `layout_epoch` | INTEGER | NOT NULL | 写入时布局版本 |
| `store_id` | TEXT | NOT NULL | 物理目标 |
| `etag` | TEXT | NULL | 可选校验标签 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

约束：
- `CHECK(state IN (1,2,3,4))`
- `CHECK(size >= 0)`
- `INDEX(state, updated_at)`

### 2.3 `link_index`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `src_id` | TEXT | NOT NULL | 源对象/块 ID |
| `link_type` | INTEGER | NOT NULL | 1=same_as,2=part_of,3=external_file |
| `dst_id` | TEXT | NULL | 目标 chunk/object |
| `ext_path` | TEXT | NULL | external 文件路径 |
| `ext_range` | TEXT | NULL | 字节范围 |
| `qcid` | TEXT | NULL | 外部快速校验 ID |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

约束：
- `PRIMARY KEY(src_id, link_type, COALESCE(dst_id,''), COALESCE(ext_path,''))`
- `CHECK(link_type IN (1,2,3))`

### 2.4 反向索引

| 表 | 键 | 说明 |
|---|---|---|
| `link_reverse_sameas` | `dst_id -> src_id` | 查询哪些对象等价于目标 |
| `link_reverse_partof` | `dst_id -> src_id` | 查询哪些对象为目标子片段 |
| `link_reverse_external` | `ext_path -> src_id` | 查询外部文件被哪些 chunk 引用 |

### 2.5 `store_txn_journal`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `op_id` | TEXT | PK | 幂等操作 ID |
| `entity_kind` | INTEGER | NOT NULL | 1=obj,2=chunk,3=link |
| `entity_id` | TEXT | NOT NULL | 实体 ID |
| `phase` | INTEGER | NOT NULL | 1=prepared,2=entity_written,3=index_done,4=done,5=aborted |
| `payload_json` | TEXT | NOT NULL | 恢复所需上下文 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

## 3. 接口设计

```rust
#[async_trait]
pub trait NamedStore {
    async fn put_object(&self, req: PutObjectRequest) -> Result<()>;
    async fn get_object(&self, obj_id: &ObjId) -> Result<Option<NamedObject>>;

    async fn begin_chunk_write(&self, req: BeginChunkWrite) -> Result<ChunkWriteTicket>;
    async fn complete_chunk_write(&self, req: CompleteChunkWrite) -> Result<()>;
    async fn get_chunk_state(&self, chunk_id: &ChunkId) -> Result<ChunkState>;

    async fn upsert_link(&self, req: UpsertLinkRequest) -> Result<()>;
    async fn query_link(&self, id: &str) -> Result<Vec<LinkRecord>>;

    async fn query_unreferenced_obj_ids(&self, req: QueryUnreferenced) -> Result<Vec<ObjId>>;
    async fn mark_deleted_batch(&self, req: MarkDeletedBatch) -> Result<u32>;
}
```

高频复合接口：
- `complete_chunk_write` 复合执行 `chunk_index.state=complete + 写 layout_epoch/store_id + journal 推进`（单事务）。

## 4. 状态机

### 4.1 Chunk 状态

```mermaid
stateDiagram-v2
    [*] --> absent
    absent --> writing
    writing --> complete
    writing --> absent: write_failed
    complete --> deleting
    deleting --> absent
```

### 4.2 对象创建流程

```mermaid
flowchart TD
    A[put_object begin] --> B[store_txn_journal prepared]
    B --> C[写 named_object.state=staging]
    C --> D[写引用索引/反向索引]
    D --> E[state=present]
    E --> F[journal done]
```

## 5. 跨模块一致性

- 与 `store_layout`：`chunk_index=writing` 时必须持有写票据，只有 `.final` 成功后才能置 `complete`。
- 与 `fs-meta-db`：只有对象 `state=present` 才允许绑定 path。
- 与 `file_buffer`：`finalize` 期间以 `op_id` 保障幂等，重复提交不会重复写索引。

## 6. 恢复策略

- 启动扫描 `store_txn_journal.phase in (prepared, entity_written, index_done)`。
- 若实体已写索引未写，补齐索引；若索引已写实体丢失，标记 `aborted` 并触发补偿清理。
- 删除流程失败时将状态保留为 `deleting`，后台重试直到 `absent`。

## 7. 测试友好性

- 故障注入点：`after_entity_write`、`after_index_write_before_done`、`after_mark_deleting`。
- 核心断言：无“可见但不可读”对象；无“索引存在但实体缺失”的长期状态。
