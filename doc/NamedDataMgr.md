# NamedDataMgr 设计文档

## 1. 模块定位

`NamedDataMgr` 是本地 NDN 核心编排层，整合：`fs-meta-db`、`file_buffer`、`named_store`、`store_layout`。

1. 提供统一对外 API（本地接口风格）。
2. 负责跨模块事务流程编排与一致性收敛。
3. 提供对象/路径两类访问入口。

---

## 2. 分层架构

```mermaid
flowchart TD
    A[NamedDataMgr API] --> B[Orchestrator/Saga Engine]
    B --> C[fs-meta-db]
    B --> D[file_buffer]
    B --> E[named_store]
    B --> F[store_layout]
```

核心原则：

1. **先记录流程意图，再执行子步骤**。
2. **每步可幂等重放**。
3. **对外只暴露稳定状态（committed）**。

---

## 3. 对外接口（Rust 风格）

```rust
pub trait NamedDataMgr: Send + Sync {
    async fn add_file(&self, path: &str, obj_id: ObjId, opts: AddOpts) -> Result<()>;
    async fn add_dir(&self, path: &str, obj_id: ObjId, opts: AddOpts) -> Result<()>;

    async fn pull(&self, path: &str, ctx: PullContext) -> Result<PullTicket>;
    async fn pull_by_objid(&self, obj_id: ObjId, ctx: PullContext) -> Result<PullTicket>;

    async fn stat(&self, path: &str) -> Result<PathStat>;
    async fn stat_by_objid(&self, obj_id: ObjId) -> Result<ObjStat>;

    async fn delete(&self, path: &str, opts: DeleteOpts) -> Result<()>;
    async fn move_path(&self, old_path: &str, new_path: &str, opts: MoveOpts) -> Result<()>;
    async fn copy_path(&self, src: &str, dst: &str, opts: CopyOpts) -> Result<()>;
    async fn list(&self, path: &str, pos: u32, page_size: u32, opts: ListOpts) -> Result<ListResp>;

    async fn open_reader(&self, path: &str, opts: OpenReaderOpts) -> Result<ReaderHandle>;
    async fn open_reader_by_id(&self, obj_id: ObjId, opts: OpenReaderByIdOpts) -> Result<ReaderHandle>;
    async fn get_object(&self, obj_id: ObjId) -> Result<NamedObject>;

    async fn create_dir(&self, path: &str, opts: CreateDirOpts) -> Result<()>;
    async fn create_file(&self, path: &str, expect_size: Option<u64>, opts: CreateFileOpts) -> Result<FileHandle>;
    async fn append(&self, file: &FileHandle, data: &[u8], opts: AppendOpts) -> Result<AppendResp>;
    async fn flush(&self, file: &FileHandle) -> Result<()>;
    async fn close_file(&self, file: FileHandle, opts: CloseFileOpts) -> Result<CloseResp>;
    async fn cacl_name(&self, path: &str, opts: CaclOpts) -> Result<CaclResp>;
    async fn snapshot(&self, src: &str, target: &str, opts: SnapshotOpts) -> Result<()>;

    async fn erase_obj_by_id(&self, obj_id: ObjId, opts: EraseOpts) -> Result<EraseResp>;
}
```

高频复合接口建议：

1. `create_append_close_commit(req)`：减少跨模块 round-trip。
2. `resolve_list_open(req)`：`resolve inner-path + list/open` 一次执行。

---

## 4. 统一流程编排（Saga）

### 4.1 写文件主流程

```mermaid
flowchart TD
    A[create_file] --> B[fs-meta-db 获取 lease + working]
    B --> C[file_buffer create session]
    C --> D[append*]
    D --> E[close_file 冻结写]
    E --> F[cacl_name: file_buffer -> obj/chunks]
    F --> G[named_store 提交对象索引]
    G --> H[fs-meta-db working->committed 切换]
    H --> I[释放 lease + done]
```

### 4.2 失败恢复总流程

```mermaid
flowchart TD
    A[启动恢复器] --> B[扫描各模块 op_journal/store_op/buffer_op]
    B --> C[按 op_id 聚合阶段]
    C --> D{可前滚?}
    D -- 是 --> E[继续执行下一阶段]
    D -- 否 --> F[补偿回滚到稳定态]
    E --> G[标记 done]
    F --> G
```

---

## 5. 一致性策略（重点）

1. **半完成标记**：每个流程必须先写 `prepared`，直到 `done` 才算完成。
2. **对象创建不残留半状态**：
   - 未提交到 path 前仅在 working/临时索引可见。
   - 失败时可清理或恢复重试，不暴露给普通读。
3. **对象更新不更新一半**：
   - 采用“新对象构建 + 指针切换”。
   - 失败前可继续读旧对象。
4. **对象删除可恢复**：
   - 删除标记 + 重试队列。
   - 清理失败对象保留可观测状态。
5. **冲突识别**：
   - 同 path 操作通过 `lease/fence` 串行化。
   - 同 obj 的激活与清理通过 `op seq + state` 判冲突并等待。

---

## 6. inner-path 与 list/open 语义

1. 使用 `fs-meta-db.resolve_path_longest_prefix` 获取根路径与 `inner-path`。
2. `open_reader(path)`：
   - committed 且已物化 => 返回 reader。
   - committed 但未物化 => `NEED_PULL`。
   - working => 默认 `PATH_BUSY`（可配置同 session 允许）。
3. `list(path)` 支持把命中的 `inner-path` 当作逻辑子目录继续枚举。

---

## 7. 状态可观测

### 7.1 `PathStat`

| 字段 | 说明 |
|---|---|
| `path` | 请求路径 |
| `state` | committed/working/deleting |
| `obj_id` | 当前提交对象 |
| `materialization` | not_pulled/pulling/ready/error |
| `lease` | 可选，写会话信息 |
| `last_error` | 最近错误 |

### 7.2 `ObjStat`

| 字段 | 说明 |
|---|---|
| `obj_id` | 对象 |
| `exists` | 是否登记在 named_store |
| `materialization` | 本地物化状态 |
| `chunk_progress` | 已完成/总数 |
| `ref_state` | live/zombie/pending |

---

## 8. 测试友好设计

1. 全链路故障注入矩阵：`before_phase_transition(op,phase)`。
2. 提供 `dry_run` 和 `replay(op_id)` 接口用于恢复测试。
3. 并发压测：同 path 写冲突、同 chunk 并发 pull、清理与激活竞争。

---

## 9. 服务封装关系

`NamedDataMgr` 仅逻辑分层，最终由 `NdnService` 对外封装；本地调用与远程调用语义保持一致。
