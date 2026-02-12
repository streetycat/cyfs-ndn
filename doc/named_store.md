# named_store 设计文档

## 1. 模块目标与边界

`named_store` 负责 `NamedObject`、`Chunk`、`Link` 的 **实体索引与状态管理**。

1. `NamedObject/Link` 存数据库（默认 SQLite）。
2. `Chunk` 实体状态与索引在 DB，实际内容由 `store_layout` 落盘。
3. 提供统一状态机，支持恢复与重试。
4. 接口与实现分离，便于替换为分布式存储后端。

不负责：path 绑定、inner-path 解析、HTTP 协议处理。

---

## 2. 数据模型

### 2.1 `named_object`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `obj_id` | TEXT | PK | 内容寻址 ID |
| `obj_type` | INTEGER | NOT NULL | File/Dir/Other |
| `codec_ver` | INTEGER | NOT NULL | 编码版本 |
| `body` | BLOB | NOT NULL | 对象序列化数据 |
| `state` | INTEGER | NOT NULL CHECK IN (0,1,2,3) | 0=absent,1=writing,2=complete,3=corrupt |
| `ref_count` | INTEGER | NOT NULL DEFAULT 0 | 被 path/object 引用计数 |
| `create_op` | TEXT | NULL | 创建操作 ID |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

索引：`idx_named_object_state(state, updated_at)`。

### 2.2 `chunk_item`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `chunk_id` | TEXT | PK | ChunkId |
| `len` | INTEGER | NOT NULL | 字节长度 |
| `state` | INTEGER | NOT NULL CHECK IN (0,1,2,3,4) | 0=absent,1=pulling,2=writing,3=complete,4=invalid |
| `storage_kind` | INTEGER | NOT NULL CHECK IN (1,2) | 1=internal,2=link |
| `layout_epoch` | INTEGER | NOT NULL DEFAULT 0 | 当前落盘布局版本 |
| `pin_state` | INTEGER | NOT NULL DEFAULT 0 | 0=none,1=pinned |
| `qcid` | TEXT | NULL | 仅 external link 快检 |
| `last_error` | TEXT | NULL | 最近错误 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

索引：

1. `idx_chunk_state(state, updated_at)`。
2. `idx_chunk_epoch(layout_epoch)`。

### 2.3 `chunk_link`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `link_id` | INTEGER | PK AUTOINCREMENT | 主键 |
| `chunk_id` | TEXT | NOT NULL | 逻辑 chunk |
| `link_type` | INTEGER | NOT NULL CHECK IN (1,2,3) | 1=same_as,2=part_of,3=external_file |
| `target_id` | TEXT | NULL | same_as/part_of 的目标 chunk |
| `ext_path` | TEXT | NULL | external 文件路径 |
| `range_start` | INTEGER | NULL | 外部范围起点 |
| `range_len` | INTEGER | NULL | 外部范围长度 |
| `qcid` | TEXT | NULL | 访问前快检值 |
| `is_valid` | INTEGER | NOT NULL DEFAULT 1 | link 是否有效 |
| `created_at` | INTEGER | NOT NULL | 创建时间 |

约束：

1. `UNIQUE(chunk_id, link_type, target_id, ext_path, range_start, range_len)`。
2. `CHECK(link_type=3 OR ext_path IS NULL)`。
3. `CHECK(link_type<>3 OR ext_path IS NOT NULL)`。

### 2.4 `obj_chunk_map`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `obj_id` | TEXT | PK(part) | 对象 |
| `chunk_index` | INTEGER | PK(part) | 序号 |
| `chunk_id` | TEXT | NOT NULL | 内容块 |
| `offset` | INTEGER | NOT NULL | 逻辑偏移 |
| `len` | INTEGER | NOT NULL | 逻辑长度 |

索引：`idx_obj_chunk_chunk(chunk_id)`，用于反查引用。

### 2.5 `store_op`（跨模块流程日志）

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `op_id` | TEXT | PK | 流程 ID |
| `op_type` | TEXT | NOT NULL | put_obj/pull_chunk/erase... |
| `target_id` | TEXT | NOT NULL | obj_id/chunk_id |
| `state` | INTEGER | NOT NULL CHECK IN (0,1,2,3,4) | 0=prepared,1=db_done,2=layout_done,3=finalizing,4=done |
| `payload` | BLOB | NOT NULL | 重放参数 |
| `retry_count` | INTEGER | NOT NULL DEFAULT 0 | 重试次数 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

---

## 3. Rust 接口

```rust
pub trait NamedStore: Send + Sync {
    // 高频复合：对象写入 + chunk 映射 + 引用计数
    async fn put_object_with_chunks(&self, req: PutObjectReq) -> Result<PutObjectResp>;

    // 高频复合：chunk 状态变更 + layout 信息更新
    async fn commit_chunk_placement(&self, req: CommitChunkReq) -> Result<()>;

    async fn get_object(&self, obj_id: &ObjId) -> Result<Option<NamedObjectRecord>>;
    async fn get_chunk_item(&self, chunk_id: &ChunkId) -> Result<Option<ChunkItemRecord>>;

    async fn set_chunk_state(&self, req: SetChunkStateReq) -> Result<()>;
    async fn set_object_state(&self, req: SetObjectStateReq) -> Result<()>;

    async fn upsert_link(&self, req: UpsertLinkReq) -> Result<()>;
    async fn get_link(&self, chunk_id: &ChunkId) -> Result<Option<LinkRecord>>;

    // 反向查询
    async fn reverse_same_as(&self, target_chunk: &ChunkId, page: PageReq) -> Result<Page<LinkRecord>>;
    async fn reverse_part_of(&self, target_chunk: &ChunkId, page: PageReq) -> Result<Page<LinkRecord>>;
    async fn reverse_external_file(&self, ext_path: &str, page: PageReq) -> Result<Page<LinkRecord>>;

    // 恢复
    async fn list_incomplete_store_ops(&self, limit: u32) -> Result<Vec<StoreOpRecord>>;
    async fn resume_store_op(&self, op_id: &str) -> Result<()>;
}
```

---

## 4. 状态机与流程

### 4.1 `chunk_item.state`

```mermaid
stateDiagram-v2
    [*] --> absent
    absent --> pulling: pull start
    absent --> writing: local put start
    pulling --> complete: verify+rename ok
    writing --> complete: verify+rename ok
    pulling --> invalid: checksum fail
    writing --> invalid: checksum fail
    invalid --> absent: cleanup/retry
```

### 4.2 `put_object_with_chunks`

```mermaid
flowchart TD
    A[prepare store_op] --> B[事务写 named_object(state=writing)]
    B --> C[写 obj_chunk_map]
    C --> D[更新 chunk/item 引用计数]
    D --> E[COMMIT db_done]
    E --> F[通知 store_layout 确认块可读]
    F --> G[set object/chunk complete]
    G --> H[store_op done]
```

### 4.3 `erase` 一致性

```mermaid
flowchart TD
    A[收到 erase_obj_by_id] --> B[mark object/chunks state=deleting]
    B --> C[调用 store_layout 删除实体]
    C --> D{全部删除成功?}
    D -- 是 --> E[state=absent, done]
    D -- 否 --> F[记录 last_error + retry]
```

---

## 5. 一致性与并发

1. 相同 `ChunkId` 写入由 `store_layout` 提供单飞（singleflight），`named_store` 仅接受一次最终提交。
2. `put_object_with_chunks` 原子提交 DB 侧索引，避免对象映射半写入。
3. 清理与激活冲突：以 `state + updated_at + op_id` 比较，后到请求等待前序流程完成。
4. 异常重启：`state in (writing,pulling,deleting)` 且超时项进入恢复扫描队列。

---

## 6. 测试友好性

1. 故障注入点：`before_layout_commit`, `after_db_commit_before_state_complete`。
2. 支持模拟 `qcid` 失效场景，验证 `external_file` 访问拒绝。
3. 提供幂等重放测试：同 `op_id` 重放不得产生重复索引。

---

## 7. 向后兼容

1. `obj_type/link_type/state` 预留枚举值，新增类型不破坏旧表。
2. `body/payload` 使用版本化编码。
3. 可替换后端时保持 trait 不变，迁移由 adapter 完成。
