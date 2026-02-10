# named_store 设计文档

## 1. 模块定位

`named_store`负责`NamedObject`、`Chunk`、`Link`的存储实体索引与状态管理：

- `NamedObject`与`Link`元数据落库（默认SQLite，后续可替换）。
- `Chunk`实体信息（位置、校验、状态）落库，实体内容由`store_layout`持有。
- 提供对象/块状态机、索引查询、幂等写入。
- 不负责`path`绑定语义（由`fs-meta-db`负责）。

## 2. 数据模型

### 2.1 `named_object`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `obj_id` | TEXT | PK | 对象ID（内容寻址） |
| `obj_type` | INTEGER | NOT NULL | 类型枚举（File/Dir/ChunkList/...） |
| `codec_ver` | INTEGER | NOT NULL | 编解码版本 |
| `body_blob` | BLOB | NOT NULL | 对象body |
| `state` | INTEGER | NOT NULL | 1=Pending,2=Complete,3=Deleting,4=Deleted |
| `materialized` | INTEGER | NOT NULL DEFAULT 0 | 本地是否已物化 |
| `ref_epoch` | INTEGER | NOT NULL DEFAULT 0 | 引用版本戳 |
| `created_at` | INTEGER | NOT NULL | 创建时间 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

### 2.2 `chunk_record`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `chunk_id` | TEXT | PK | ChunkId |
| `size` | INTEGER | NOT NULL | 字节数 |
| `sha256` | TEXT | NOT NULL | 强校验摘要 |
| `store_locator` | TEXT | NOT NULL | 物理位置句柄（store_id + 相对路径） |
| `layout_epoch` | INTEGER | NOT NULL | 写入时layout版本 |
| `state` | INTEGER | NOT NULL | 1=Absent,2=Writing,3=Complete,4=Corrupted,5=Deleting |
| `source_mask` | INTEGER | NOT NULL DEFAULT 0 | 来源位图（本地写/远端pull/修复） |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

约束：

- CHECK：`size >= 0`。
- 索引：`(state, updated_at)`用于后台修复与清理。

### 2.3 `chunk_link`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `link_id` | TEXT | PK | 链接记录ID |
| `from_chunk_id` | TEXT | NOT NULL | 源Chunk |
| `link_type` | INTEGER | NOT NULL | 1=SameAs,2=PartOf,3=ExternalFile |
| `to_chunk_id` | TEXT | NULL | SameAs/PartOf目标 |
| `range_start` | INTEGER | NULL | PartOf起始 |
| `range_len` | INTEGER | NULL | PartOf长度 |
| `ext_path` | TEXT | NULL | ExternalFile路径 |
| `ext_qcid` | TEXT | NULL | 快速校验ID |
| `state` | INTEGER | NOT NULL | 1=Active,2=Invalid |

约束：

- 索引：`(from_chunk_id, link_type)`。
- CHECK：`ExternalFile`必须有`ext_path`，`PartOf`必须有`to_chunk_id + range`。

### 2.4 `store_op_journal`

用于跨模块恢复：记录对象/块写入、删除、状态迁移步骤。

## 3. 异步接口

```rust
#[async_trait]
pub trait NamedStore {
    async fn put_named_object(&self, req: PutObjectReq) -> Result<PutObjectResp>;
    async fn get_named_object(&self, obj_id: &ObjId) -> Result<Option<NamedObject>>;

    async fn prepare_chunk_write(&self, req: PrepareChunkReq) -> Result<PrepareChunkResp>;
    async fn commit_chunk_write(&self, req: CommitChunkReq) -> Result<()>;
    async fn abort_chunk_write(&self, req: AbortChunkReq) -> Result<()>;

    async fn get_chunk_record(&self, chunk_id: &ChunkId) -> Result<Option<ChunkRecord>>;
    async fn upsert_chunk_link(&self, req: UpsertLinkReq) -> Result<()>;
    async fn resolve_chunk_reader(&self, req: ResolveChunkReq) -> Result<ResolveChunkResp>;

    async fn mark_object_state(&self, req: MarkObjectStateReq) -> Result<()>;
    async fn mark_chunk_state(&self, req: MarkChunkStateReq) -> Result<()>;

    // 高频复合接口：对象入库 + 引用对象状态更新，同事务提交
    async fn put_object_with_refs(&self, req: PutObjectWithRefsReq) -> Result<()>;
}
```

## 4. 状态机

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> Writing : prepare_chunk_write
    Writing --> Complete : commit_chunk_write
    Writing --> Absent : abort_chunk_write
    Complete --> Corrupted : verify_failed
    Complete --> Deleting : delete_start
    Deleting --> Deleted : delete_done
    Deleting --> Complete : rollback
```

## 5. 一致性与恢复

- 块写入按`prepare -> fs write -> verify -> commit`，DB状态先到`Writing`，完成后才`Complete`。
- 删除按`Deleting`半状态，物理删除成功后置`Deleted`，失败由恢复任务继续。
- 前台请求全部携带`op_id`实现幂等，重复请求返回同结果。
- 与`fs-meta-db`并发冲突通过`obj_id/chunk_id`资源锁串行化。

## 6. 读写流程图

```mermaid
flowchart TD
    A[put chunk] --> B[prepare_chunk_write]
    B --> C[store_layout写tmp/final]
    C --> D[sha256校验]
    D --> E[commit_chunk_write]
    E --> F[state=Complete]
    D --> X[校验失败]
    X --> Y[abort_chunk_write]
```

## 7. 跨模块一致性协同

- 与`store_layout`：`finalize_chunk_write`成功后才能`commit_chunk_write`。
- 与`fs-meta-db`：对象未`Complete`前不可被path提交为`Committed`。
- 与`file_buffer`：会话到`Committing`后仅允许一个`op_id`执行对象化提交。
- 与`NamedDataMgr`：失败后依赖协调日志重放，不允许直接跳过中间状态。

## 8. 测试建议

- failpoint：`after_prepare_chunk`,`before_commit_chunk`,`before_delete_final`。
- 属性测试：随机崩溃点后恢复，保证最终`Writing/Deleting`可收敛。
- 并发测试：同`ChunkId`并发写入只允许一个生效。
