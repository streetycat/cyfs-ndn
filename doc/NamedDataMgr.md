# NamedDataMgr 设计文档

## 1. 模块定位

`NamedDataMgr`是整体NDN方案的编排核心：

- 编排`fs-meta-db`、`named_store`、`store_layout`、`file_buffer`。
- 对外提供统一接口（path访问、obj/chunk访问、pull、写入提交）。
- 提供跨模块一致性保证、恢复任务与冲突仲裁。

## 2. 统一接口（对外）

```rust
#[async_trait]
pub trait NamedDataMgr {
    async fn stat(&self, req: StatReq) -> Result<StatResp>;
    async fn list(&self, req: ListReq) -> Result<ListResp>;

    async fn open_reader(&self, req: OpenReaderReq) -> Result<DataReader>;
    async fn open_reader_by_id(&self, req: OpenReaderByIdReq) -> Result<DataReader>;
    async fn get_object(&self, req: GetObjectReq) -> Result<NamedObject>;

    async fn add_file(&self, req: AddFileReq) -> Result<()>;
    async fn add_dir(&self, req: AddDirReq) -> Result<()>;
    async fn move_path(&self, req: MovePathReq) -> Result<()>;
    async fn delete_path(&self, req: DeletePathReq) -> Result<()>;

    async fn create_file(&self, req: CreateFileReq) -> Result<WriteHandle>;
    async fn append(&self, req: AppendReq) -> Result<()>;
    async fn close_file(&self, req: CloseFileReq) -> Result<()>;
    async fn commit_file(&self, req: CommitFileReq) -> Result<ObjId>; // 原cacl_name语义

    async fn pull(&self, req: PullReq) -> Result<PullTaskId>;
    async fn pull_by_objid(&self, req: PullByObjReq) -> Result<PullTaskId>;

    async fn erase_obj_by_id(&self, req: EraseObjReq) -> Result<()>;
}
```

## 3. 跨模块事务编排

### 3.1 协调日志 `ndm_coord_op`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `op_id` | TEXT | PK | 幂等键 |
| `op_type` | TEXT | NOT NULL | Create/Update/Delete/Pull |
| `resource_key` | TEXT | NOT NULL | path或obj |
| `state` | INTEGER | NOT NULL | 1=Init,2=FsPrepared,3=StorePrepared,4=LayoutPrepared,5=Committed,6=Rollback,7=Done |
| `payload_json` | TEXT | NOT NULL | 步骤参数 |
| `retry_count` | INTEGER | NOT NULL DEFAULT 0 | 重试次数 |
| `next_retry_at` | INTEGER | NULL | 下次恢复时间 |

### 3.2 编排原则

- **先标记后执行**：先写协调日志状态，再调用下游模块。
- **可重试步骤幂等**：所有子模块接口必须支持`op_id`幂等。
- **失败可恢复**：状态未`Done`时，重启后自动扫描恢复。
- **冲突串行化**：同`resource_key`同一时间只跑一个协调操作。

## 4. 关键流程

### 4.1 新建/更新文件提交流程

```mermaid
flowchart TD
    A[create_file + append + close] --> B[ndm_coord_op Init]
    B --> C[FsPrepared: 校验租约与working闭合]
    C --> D[StorePrepared: 生成chunk计划/对象草稿]
    D --> E[LayoutPrepared: chunk写入tmp->final]
    E --> F[Committed: named_store标记Complete]
    F --> G[Fs Commit: path切换到新obj]
    G --> H[Done]
    E --> X[失败]
    X --> Y[Rollback/重试计划]
```

### 4.2 删除流程

- path删除先在`fs-meta-db`转`Deleting`。
- 再更新`obj_ref_live`与`named_store`可回收标记。
- 实体删除由后台GC按批执行，完成后写`Done`。

## 5. 冲突控制

- 同路径写：依赖`fs-meta-db`租约冲突拒绝。
- GC与激活冲突：`resource_key=obj:{id}`锁；激活优先可配置。
- 后发请求识别前序半完成状态并等待/协作恢复，而非盲目失败。

## 6. 复合高频接口

为减少频繁DB事务，提供：

- `commit_working_file_atomic`：`close + chunk入库 + object入库 + path提交`一次协同调用。
- `pull_and_bind_atomic`：`pull_by_objid + materialize + bind_path`复合事务。
- `batch_mark_gc_candidates`：批量标记与批量删除确认。

## 7. 状态机（对象生命周期视角）

```mermaid
stateDiagram-v2
    [*] --> New
    New --> Materializing : pull/create start
    Materializing --> Available : all chunks/object complete
    Materializing --> Repairing : crash or partial
    Repairing --> Available : recover success
    Available --> Unreferenced : path unbind
    Unreferenced --> Deleting : gc delete start
    Deleting --> Deleted : erase done
    Deleting --> Repairing : delete interrupted
```

## 8. 可观测性

- 指标：`ndm_op_latency`, `recover_queue_len`, `conflict_wait_ms`, `pull_inflight`。
- 事件审计：每次状态迁移写结构化事件（含`op_id`、resource、旧新状态）。
- 提供`admin/recover_now`与`admin/query_stuck_ops`接口。
