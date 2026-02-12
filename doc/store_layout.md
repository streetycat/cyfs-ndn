# store_layout（placement）设计文档

## 1. 模块目标

`store_layout` 负责 `Chunk/Obj` 内容实体的 **物理落位、读写 IO 与介质抽象**。

1. 根据 `ChunkId/ObjId` 决定存储路径（本地或未来分布式）。
2. 提供统一 `Reader/Writer` 接口。
3. 对同 `ChunkId` 的并发写执行单飞：仅一个写有效，其他等待结果。
4. 写入采用 `{ChunkId}.tmp -> {ChunkId}.final` 原子提交。

---

## 2. 抽象模型

### 2.1 核心对象

| 对象 | 说明 |
|---|---|
| `LayoutEpoch` | placement 配置版本，读可最多回退 2 个版本 |
| `StoreTarget` | 物理存储单元（本地目录/远端节点/对象存储桶） |
| `PlacementPlan` | 输入 ID 输出目标列表（主副本顺序） |
| `WriteFlight` | 单飞写上下文，按 `ChunkId` 互斥 |

### 2.2 `target_catalog`（配置表）

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `store_id` | TEXT | PK | 存储单元 ID |
| `kind` | INTEGER | NOT NULL CHECK IN (1,2,3) | 1=local_fs,2=remote_ndn,3=object_store |
| `root` | TEXT | NOT NULL | 根路径/地址 |
| `weight` | INTEGER | NOT NULL DEFAULT 100 | 权重 |
| `status` | INTEGER | NOT NULL CHECK IN (0,1,2) | 0=offline,1=online,2=readonly |
| `props` | BLOB | NULL | 扩展配置 |

### 2.3 `layout_epoch`（布局版本）

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `epoch` | INTEGER | PK | 版本号 |
| `selector` | TEXT | NOT NULL | 选择器名称 |
| `selector_conf` | BLOB | NOT NULL | 选择器参数 |
| `is_current` | INTEGER | NOT NULL DEFAULT 0 | 当前版本标记 |
| `created_at` | INTEGER | NOT NULL | 创建时间 |

约束：`UNIQUE(is_current) WHERE is_current=1`。

### 2.4 `placement_index`（实体位置索引）

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `content_id` | TEXT | PK(part) | chunk_id 或 obj_id |
| `content_type` | INTEGER | PK(part) | 1=chunk,2=obj |
| `epoch` | INTEGER | PK(part) | 写入时布局版本 |
| `store_id` | TEXT | PK(part) | 存储位置 |
| `rel_path` | TEXT | NOT NULL | 相对路径 |
| `state` | INTEGER | NOT NULL CHECK IN (0,1,2) | 0=tmp,1=final,2=deleted |
| `size` | INTEGER | NOT NULL | 大小 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

---

## 3. Rust 接口

```rust
pub trait StoreLayout: Send + Sync {
    async fn select_targets(&self, req: SelectTargetsReq) -> Result<PlacementPlan>;

    // 单飞写: 相同 chunk_id 的并发写共享同一 future
    async fn open_chunk_writer(&self, req: OpenChunkWriterReq) -> Result<ChunkWriterHandle>;
    async fn append_chunk(&self, handle: &ChunkWriterHandle, data: &[u8]) -> Result<()>;
    async fn finalize_chunk(&self, handle: ChunkWriterHandle, sha256: &str) -> Result<FinalizeChunkResp>;

    async fn open_chunk_reader(&self, req: OpenChunkReaderReq) -> Result<ChunkReaderHandle>;
    async fn open_obj_reader(&self, req: OpenObjReaderReq) -> Result<ObjReaderHandle>;

    async fn delete_content(&self, req: DeleteContentReq) -> Result<DeleteContentResp>;
    async fn list_orphan_tmp(&self, req: ListTmpReq) -> Result<Vec<TmpFileRecord>>;
    async fn cleanup_tmp(&self, req: CleanupTmpReq) -> Result<u64>;
}
```

高频复合接口建议：`put_chunk_atomic(req)`，内部完成 `open -> append* -> finalize`，减少多次 DB/锁往返。

---

## 4. 关键流程

### 4.1 Chunk 写入原子提交

```mermaid
flowchart TD
    A[请求写 ChunkId] --> B[Singleflight 按 ChunkId 加锁]
    B --> C{已有进行中写?}
    C -- 是 --> D[等待已有写完成并复用结果]
    C -- 否 --> E[创建 {id}.tmp]
    E --> F[流式 append]
    F --> G[flush/fsync 可选]
    G --> H[校验 sha256]
    H --> I[rename 为 {id}.final]
    I --> J[更新 placement_index state=final]
    J --> K[释放 singleflight]
```

### 4.2 读取回退最多 2 版

```mermaid
flowchart TD
    A[open_reader(content_id)] --> B[查 current epoch 目标]
    B --> C{命中?}
    C -- 是 --> D[返回 reader]
    C -- 否 --> E[回退 epoch-1]
    E --> F{命中?}
    F -- 是 --> D
    F -- 否 --> G[回退 epoch-2]
    G --> H{命中?}
    H -- 是 --> D
    H -- 否 --> I[NOT_FOUND]
```

### 4.3 跨节点 pull 归一化

```mermaid
flowchart TD
    A[从节点N1 pull ChunkId] --> B[写入 singleflight key=ChunkId]
    A2[从节点N2 pull ChunkId] --> B
    B --> C[仅一次落盘]
    C --> D[多个请求共享完成结果]
```

---

## 5. 一致性与恢复

1. `.tmp` 文件启动扫描：
   - 若对应 `placement_index=tmp` 且超时，删除并回滚状态。
   - 若已存在 `.final`，删除残留 `.tmp`。
2. `rename` 失败时不得更新 `state=final`，保证“索引可读 => 文件一定可读”。
3. 单飞上下文崩溃后通过超时释放，后续请求可重建写流程。
4. 删除失败记录到 `DeleteContentResp.partial_failed` 并进入重试队列。

---

## 6. 网络与流式策略

1. 发送端遵循“能发即发”，不做大块内存聚合。
2. 支持 `append` 多次调用，末尾单次 `finalize` 提交。
3. 接收端按块落盘并在末端校验，避免网络突发拥塞与内存峰值。

---

## 7. 测试设计

1. 故障注入：`after_tmp_create`, `before_rename`, `after_rename_before_index`。
2. 并发测试：100 并发同 `ChunkId` 写，仅一次真实 IO。
3. 版本回退测试：current miss、epoch-1 hit、epoch-2 miss 等组合。

---

## 8. 向后兼容

1. `target_catalog.kind/props` 可扩展新介质。
2. `placement_index` 以 `content_type` 区分 chunk/obj，后续可加更多内容类型。
3. 新 selector 通过 `selector_conf` 扩展，不改调用接口。
