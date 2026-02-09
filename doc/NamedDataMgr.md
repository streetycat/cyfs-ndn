# NamedDataMgr 模块设计

## 1. 模块定位

`NamedDataMgr` 负责编排 `fs-meta-db`、`file_buffer`、`named_store`、`store_layout`，对外提供统一 NDN 接口。

- 对外暴露 path 读写、按 ObjId 读写、pull/materialize、状态查询、驱逐/删除。
- 保证跨模块一致性与可恢复性。
- 处理并发冲突、幂等、重试、后台恢复任务。

## 2. 对外接口（统一 API）

```rust
#[async_trait]
pub trait NamedDataMgr {
    // 路径绑定
    async fn bind_file(&self, req: BindFileReq) -> Result<()>;
    async fn bind_dir(&self, req: BindDirReq) -> Result<()>;
    async fn unbind_path(&self, req: UnbindReq) -> Result<()>;
    async fn move_path(&self, req: MovePathReq) -> Result<()>;
    async fn copy_path(&self, req: CopyPathReq) -> Result<()>;

    // 查询与读取
    async fn stat_path(&self, path: &str) -> Result<PathStat>;
    async fn stat_obj(&self, obj_id: &ObjId) -> Result<ObjStat>;
    async fn list_path(&self, req: ListReq) -> Result<ListResp>;
    async fn open_reader(&self, req: OpenReaderReq) -> Result<ReaderHandle>;
    async fn open_reader_by_id(&self, req: OpenReaderByIdReq) -> Result<ReaderHandle>;
    async fn get_object(&self, obj_id: &ObjId) -> Result<NamedObject>;

    // pull / 缓存
    async fn pull_path(&self, req: PullPathReq) -> Result<PullTaskId>;
    async fn pull_obj(&self, req: PullObjReq) -> Result<PullTaskId>;

    // 写入（严格单写）
    async fn create_file_writer(&self, req: CreateFileWriterReq) -> Result<FileWriter>;
    async fn append_file(&self, req: AppendReq) -> Result<()>;
    async fn close_file_writer(&self, req: CloseWriterReq) -> Result<()>;
    async fn commit_file(&self, req: CommitFileReq) -> Result<ObjId>; // 原 cacl_name

    // 运维
    async fn erase_obj_local(&self, req: EraseObjReq) -> Result<()>;
    async fn query_zombie_objs(&self, req: QueryZombieReq) -> Result<Vec<ObjId>>;
    async fn batch_delete_zombies(&self, req: DeleteZombieReq) -> Result<u32>;
}
```

## 3. 跨模块一致性总设计

### 3.1 全局操作日志 `ndm_op_journal`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `op_id` | TEXT | PK | 全局幂等键 |
| `op_kind` | INTEGER | NOT NULL | 1=create,2=update,3=delete,4=pull,5=gc |
| `resource_key` | TEXT | NOT NULL | 路径或对象键，用于冲突检测 |
| `phase` | INTEGER | NOT NULL | 1=prepared,2=meta_done,3=data_done,4=finalized,5=aborted |
| `retry_after` | INTEGER | NULL | 下次重试时间 |
| `error_code` | TEXT | NULL | 最近失败 |
| `payload_json` | TEXT | NOT NULL | 上下文快照 |

约束：
- `UNIQUE(op_kind, resource_key, phase) WHERE phase IN (1,2,3)` 防止同资源并发修改。
- `CHECK(phase IN (1,2,3,4,5))`。

### 3.2 执行原则

- 先 `prepared` 再跨模块推进，任何阶段崩溃都可恢复。
- 每阶段写“半完成标记”，不依赖异常处理回调。
- 失败策略：优先重试；不可重试时执行补偿回滚；补偿失败则标记需人工介入。

## 4. 关键流程

### 4.1 创建/更新对象流程

```mermaid
flowchart TD
    A[创建 op_id prepared] --> B[fs-meta-db: 申请租约/写 working]
    B --> C[file_buffer: 拉取或接收chunk]
    C --> D[named_store+store_layout: 写实体并索引]
    D --> E[fs-meta-db: path 指向 committed obj]
    E --> F[op finalized]
    C --> X[失败: 记录 error + retry_after]
    D --> X
    E --> X
```

### 4.2 删除流程

```mermaid
flowchart TD
    A[prepared] --> B[fs-meta-db 解绑并标记对象候选]
    B --> C[named_store 标记 deleting]
    C --> D[store_layout 清理实体]
    D --> E[named_store 置 absent]
    E --> F[finalized]
```

## 5. 冲突与并发控制

- 使用 `resource_key`（`path:/a/b` 或 `obj:sha256:...`）做全局锁。
- 后发操作检测到在途操作（phase 1~3）则等待或返回 `RESOURCE_BUSY`。
- 允许“细粒度并发”：不同资源键可并行执行。

## 6. 崩溃恢复

- 启动恢复器扫描 `ndm_op_journal.phase in (1,2,3)`。
- 恢复顺序：按 `updated_at` 升序重放，避免新旧操作交错。
- 规则：
  - `prepared`：重新校验前置条件并开始执行；
  - `meta_done`：继续数据阶段；
  - `data_done`：补提交流程直至 `finalized`。

## 7. 测试与故障注入

- 注入点分层：
  - `after_meta_done`、`after_data_done_before_finalize`；
  - `before_compensation`、`during_gc_batch_delete`。
- 关键测试：
  - Kill 进程后重启自动恢复一致；
  - GC 与激活并发时无误删；
  - 重复请求（同 `op_id`）严格幂等。

## 8. 性能与复合接口

- 高频组合调用采用复合接口并单事务提交（如 `bind_and_pull_if_missing`）。
- 列表分页、批量删除、批量状态查询都提供批量 API，减少 DB 往返。
