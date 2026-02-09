# fs-meta-db 模块设计

## 1. 模块定位与边界

`fs-meta-db` 只负责 `path` 命名空间与对象绑定，不处理纯对象存储能力。

- 目标 1：实现 `path -> ObjId` 的强一致绑定，严格单写。
- 目标 2：记录对象生命周期（含间接引用子对象），支持查询并批量清理僵尸对象。
- 目标 3：支持 `inner-path` 解析，采用最长匹配拆分 `根path + inner-path`，避免二义性。
- 目标 4：接口与实现分离，全部提供异步接口，便于替换为分布式后端。
- 目标 5：不处理 `Path` 无关能力（如 chunk 物理写入、网络拉取）。

## 2. 核心数据模型（SQLite v1）

### 2.1 `path_binding`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `path` | TEXT | PK, NOT NULL | 规范化绝对路径，唯一键 |
| `root_obj_id` | TEXT | NOT NULL | 根对象 ObjId |
| `obj_kind` | INTEGER | NOT NULL | 1=file, 2=dir |
| `state` | INTEGER | NOT NULL | 1=committed, 2=working, 3=deleting |
| `path_version` | INTEGER | NOT NULL | CAS 版本号，每次更新 +1 |
| `write_session` | TEXT | NULL | 当前写会话 ID |
| `lease_expire_at` | INTEGER | NULL | 写租约过期时间（ms epoch） |
| `updated_at` | INTEGER | NOT NULL | 最后更新时间 |

约束说明：
- `CHECK(obj_kind IN (1,2))`
- `CHECK(state IN (1,2,3))`
- `UNIQUE(path)`
- `INDEX(root_obj_id)` 用于反向引用查询

### 2.2 `obj_ref_edge`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `parent_obj_id` | TEXT | NOT NULL | 父对象 |
| `child_obj_id` | TEXT | NOT NULL | 子对象 |
| `edge_kind` | INTEGER | NOT NULL | 1=dir_child, 2=file_content, 3=chunk_in_list |
| `created_by_op` | TEXT | NOT NULL | 由哪个操作写入 |
| `created_at` | INTEGER | NOT NULL | 创建时间 |

约束说明：
- `PRIMARY KEY(parent_obj_id, child_obj_id, edge_kind)`
- `INDEX(child_obj_id)` 用于可达性反查

### 2.3 `obj_liveness`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `obj_id` | TEXT | PK | 对象 ID |
| `strong_ref_count` | INTEGER | NOT NULL | 直接被 path 引用次数 |
| `transitive_ref_count` | INTEGER | NOT NULL | 被间接引用次数 |
| `gc_mark` | INTEGER | NOT NULL | 0=live, 1=zombie_candidate |
| `last_mark_at` | INTEGER | NOT NULL | 最近标记时间 |

约束说明：
- `CHECK(strong_ref_count >= 0)`
- `CHECK(transitive_ref_count >= 0)`
- `CHECK(gc_mark IN (0,1))`

### 2.4 `meta_txn_journal`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `op_id` | TEXT | PK | 全局操作 ID（幂等键） |
| `op_type` | INTEGER | NOT NULL | 1=bind,2=rebind,3=unbind,4=move,5=copy |
| `target_path` | TEXT | NOT NULL | 操作目标路径 |
| `phase` | INTEGER | NOT NULL | 1=prepared,2=applied,3=done,4=aborted |
| `payload_json` | TEXT | NOT NULL | 参数与快照（补偿/重放） |
| `error_code` | TEXT | NULL | 失败原因 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

约束说明：
- `CHECK(phase IN (1,2,3,4))`
- 启动恢复仅扫描 `phase IN (1,2)`。

## 3. 接口设计（异步、语义化命名）

```rust
#[async_trait]
pub trait FsMetaDb {
    // 解析访问路径，按最长匹配返回根 path + inner_path + 根对象
    async fn resolve_path(&self, access_path: &str) -> Result<ResolvedPath>;

    // 绑定（含首次绑定与覆盖绑定）并事务性更新可达性
    async fn bind_path(&self, req: BindPathRequest) -> Result<BindPathResult>;

    // 解绑并事务性更新可达性
    async fn unbind_path(&self, req: UnbindPathRequest) -> Result<()>;

    // 子树枚举（支持 inner_path）
    async fn list_children(&self, req: ListRequest) -> Result<ListResult>;

    // 写租约：申请/续租/释放
    async fn acquire_write_lease(&self, req: LeaseRequest) -> Result<LeaseToken>;
    async fn renew_write_lease(&self, token: &LeaseToken) -> Result<()>;
    async fn release_write_lease(&self, token: &LeaseToken) -> Result<()>;

    // 僵尸对象查询与批量删除准备
    async fn query_zombie_obj_ids(&self, req: ZombieQuery) -> Result<Vec<ObjId>>;
    async fn mark_zombie_deleted(&self, req: ZombieDeleteMark) -> Result<()>;
}
```

高频复合接口（减少 DB 往返）：
- `bind_path` 内部复合 `挂载冲突校验 + 路径更新 + 引用计数变更 + 日志推进`，单事务完成。
- `resolve_path + list_children` 支持共享只读事务，减少重复索引扫描。

## 4. inner-path 规则

- 访问时对 `access_path` 做最长前缀匹配，得到唯一 `root_path`。
- `inner_path = access_path - root_path`，为空时直接指向根对象。
- 若 `root_path` 不存在，返回 `NOT_FOUND`。
- 若存在多个等长候选（理论不应出现），视为元数据损坏并返回 `META_CORRUPTED`。

## 5. 一致性与恢复设计

### 5.1 状态机

```mermaid
stateDiagram-v2
    [*] --> prepared
    prepared --> applied: 本地事务提交
    applied --> done: NamedDataMgr 完成跨模块提交
    prepared --> aborted: 本地校验失败
    applied --> prepared: 进程崩溃后恢复重试
```

### 5.2 绑定流程（支持异常中断恢复）

```mermaid
flowchart TD
    A[开始 bind_path] --> B[写 meta_txn_journal.phase=prepared]
    B --> C[校验挂载互斥/租约/fence]
    C --> D[事务更新 path_binding + obj_liveness + obj_ref_edge]
    D --> E[phase=applied]
    E --> F[通知 NamedDataMgr 推进全局操作]
    F --> G[phase=done]
    C --> X[校验失败 phase=aborted]
```

恢复策略：
- 启动扫描 `meta_txn_journal.phase in (prepared, applied)`。
- `prepared`：检查是否落地成功；未落地则回滚并标记 `aborted`。
- `applied`：交由 NamedDataMgr 继续执行后续模块或补偿回滚。

## 6. 并发冲突控制

- 以 `path` 为粒度加逻辑锁（租约 + `path_version` CAS）。
- GC 与前台更新冲突时：GC 读取 `path_version`，删除前二次校验版本不变，否则放弃本次删除。
- 对同一 `ObjId` 的“激活/清理”操作通过 `obj_liveness` 行级锁串行化。

## 7. 测试友好性

- 提供故障注入点：`before_txn_commit`、`after_txn_commit_before_phase_update`、`after_phase_applied`。
- 每个注入点可模拟 `panic/kill -9/IO error`。
- 恢复测试断言：重启后 `path_binding`、`obj_liveness`、`meta_txn_journal` 三者一致。
