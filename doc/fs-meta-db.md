# fs-meta-db 设计文档

## 1. 模块定位与边界

`fs-meta-db`负责`path`命名空间与对象引用关系的强一致元数据管理，职责仅限`Path`相关：

- 维护`path -> root_obj_id`的单写强一致绑定。
- 维护文件/目录级别`meta`信息（权限、mtime、自定义标签等）。
- 维护“对象活跃引用图”的可恢复状态（用于后续僵尸对象查询与清理）。
- 提供`inner-path`最长匹配解析、子项枚举与冲突检测。
- 不存储对象内容本体、不处理Chunk实体写入。

## 2. 设计目标

- **强一致绑定**：单事务完成路径绑定更新与引用计数变化。
- **严格单写**：同一路径同一时刻仅一个写租约。
- **可恢复流程**：异常终止后可基于日志恢复到一致状态。
- **异步接口**：接口实现解耦，便于替换为分布式后端（Raft/KV）。
- **高频复合接口**：把高频组合操作合并为单事务接口降低DB往返。

## 3. 数据模型（SQLite 参考）

> 注：字段均需在实现里附带注释；以下为逻辑模型，物理字段可等价映射。

### 3.1 `path_binding`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `pool_id` | TEXT | NOT NULL | Pool隔离域 |
| `ndm_id` | TEXT | NOT NULL | NamedDataMgr实例隔离域 |
| `path` | TEXT | NOT NULL | 规范化绝对路径 |
| `path_type` | INTEGER | NOT NULL | 1=File, 2=Dir |
| `root_obj_id` | TEXT | NOT NULL | 根对象ObjId |
| `binding_epoch` | INTEGER | NOT NULL DEFAULT 0 | 绑定版本号（CAS/冲突检测） |
| `state` | INTEGER | NOT NULL | 1=Committed,2=Working,3=Deleting |
| `meta_json` | TEXT | NOT NULL DEFAULT '{}' | 文件/目录元数据 |
| `created_at` | INTEGER | NOT NULL | 创建时间戳(ms) |
| `updated_at` | INTEGER | NOT NULL | 更新时间戳(ms) |

约束：

- 主键：`(pool_id, ndm_id, path)`。
- 索引：`(pool_id, ndm_id, root_obj_id)`用于按对象反查路径。
- CHECK：`path`必须以`/`开头并已规范化；`state`仅允许枚举值。

### 3.2 `obj_ref_live`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `pool_id` | TEXT | NOT NULL | 隔离域 |
| `ndm_id` | TEXT | NOT NULL | 隔离域 |
| `obj_id` | TEXT | NOT NULL | 被引用对象 |
| `direct_ref_count` | INTEGER | NOT NULL DEFAULT 0 | 直接被path绑定计数 |
| `transitive_ref_count` | INTEGER | NOT NULL DEFAULT 0 | 传递引用计数（由对象图展开） |
| `last_mark_epoch` | INTEGER | NOT NULL DEFAULT 0 | 最近一次标记周期 |
| `gc_hint` | INTEGER | NOT NULL DEFAULT 0 | 0=未知,1=可回收候选 |

约束：

- 主键：`(pool_id, ndm_id, obj_id)`。
- CHECK：计数不得为负。

### 3.3 `write_lease`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `pool_id` | TEXT | NOT NULL | 隔离域 |
| `ndm_id` | TEXT | NOT NULL | 隔离域 |
| `path` | TEXT | NOT NULL | 写路径 |
| `session_id` | TEXT | NOT NULL | 写会话标识 |
| `fence_token` | INTEGER | NOT NULL | 递增栅栏，防旧会话覆盖 |
| `ttl_ms` | INTEGER | NOT NULL | 租约TTL |
| `expire_at` | INTEGER | NOT NULL | 到期时间 |
| `lease_state` | INTEGER | NOT NULL | 1=Active,2=Closing,3=Expired |

约束：

- 主键：`(pool_id, ndm_id, path)`。
- 唯一：`(pool_id, ndm_id, session_id, path)`。

### 3.4 `op_journal`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `op_id` | TEXT | PK | 全局幂等操作ID |
| `pool_id` | TEXT | NOT NULL | 隔离域 |
| `ndm_id` | TEXT | NOT NULL | 隔离域 |
| `op_type` | TEXT | NOT NULL | Bind/Move/Delete/Lease等 |
| `resource_key` | TEXT | NOT NULL | 如`path:/a/b`或`obj:xx` |
| `step` | INTEGER | NOT NULL | 当前步骤序号 |
| `state` | INTEGER | NOT NULL | 1=Pending,2=Prepared,3=Committed,4=RollbackNeeded,5=Done |
| `payload_json` | TEXT | NOT NULL | 输入参数与补偿信息 |
| `error_code` | TEXT | NULL | 最后错误 |
| `updated_at` | INTEGER | NOT NULL | 更新时间戳 |

约束：

- 索引：`(pool_id, ndm_id, resource_key, state)`。
- 保证`op_id`幂等：重复调用返回同结果或可恢复结果。

## 4. inner-path 解析与枚举

### 4.1 最长匹配规则

输入完整访问路径`/a/b/c/d`：

1. 在`path_binding`中做最长前缀查找，找到根`path=/a/b`。
2. `inner_path = c/d`。
3. 返回`(root_obj_id, inner_path)`，保证唯一。

若存在两个候选（理论上由规范化和唯一键避免），返回`AMBIGUOUS_PATH`并拒绝读取。

### 4.2 子项枚举

- `list(path)`默认优先列出显式`path`子绑定。
- 若`path`绑定DirObject，可并集枚举DirObject子项；遇到挂载冲突路径时以显式path为准并标记冲突位。
- 分页游标包含`path_cursor`与`inner_cursor`，避免重复扫描。

## 5. 对外接口（异步，语义化命名）

```rust
#[async_trait]
pub trait FsMetaDb {
    async fn bind_path(
        &self,
        req: BindPathReq,
    ) -> Result<BindPathResp>; // 新增/覆盖绑定，含引用计数同步

    async fn unbind_path(
        &self,
        req: UnbindPathReq,
    ) -> Result<()>; // 解绑定并更新引用活跃状态

    async fn move_path_atomic(
        &self,
        req: MovePathReq,
    ) -> Result<()>; // 同事务搬迁旧路径->新路径

    async fn resolve_root_with_inner(
        &self,
        req: ResolvePathReq,
    ) -> Result<ResolvePathResp>; // 最长匹配解析

    async fn list_children(
        &self,
        req: ListChildrenReq,
    ) -> Result<ListChildrenResp>; // 支持inner-path分页枚举

    async fn acquire_write_lease(
        &self,
        req: AcquireLeaseReq,
    ) -> Result<LeaseGrant>; // 严格单写

    async fn renew_write_lease(&self, req: RenewLeaseReq) -> Result<()>;
    async fn release_write_lease(&self, req: ReleaseLeaseReq) -> Result<()>;

    async fn query_zombie_obj_ids(
        &self,
        req: QueryZombieReq,
    ) -> Result<QueryZombieResp>; // 查询未被引用对象

    async fn mark_obj_gc_done(
        &self,
        req: MarkGcDoneReq,
    ) -> Result<()>; // 批量清理确认

    // 高频复合接口：绑定+租约释放+引用更新，减少往返并保证事务一致
    async fn commit_working_path(
        &self,
        req: CommitWorkingReq,
    ) -> Result<CommitWorkingResp>;
}
```

## 6. 关键状态机

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> Working : acquire_write_lease + create_working
    Working --> WorkingClosed : close_file
    WorkingClosed --> Committed : commit_working_path
    Working --> Absent : abort_and_cleanup
    Committed --> Working : reopen_for_update
    Committed --> Deleting : unbind/delete start
    Deleting --> Absent : delete done
    Deleting --> Committed : rollback on failure
```

## 7. 一致性与恢复设计

### 7.1 操作两阶段（Prepare/Commit）

- `Prepare`：写`op_journal(state=Prepared)`并落地补偿信息。
- `Commit`：在同事务写`path_binding/obj_ref_live/write_lease`并将日志置`Done`。
- 崩溃恢复：扫描`Prepared/RollbackNeeded`日志按`op_type`重放或补偿。

### 7.2 并发冲突控制

- path级锁：基于`write_lease(path)`+`fence_token`。
- obj级锁：后台GC与前台激活冲突时，按`obj_id`资源锁串行化。
- 事务CAS：更新时校验`binding_epoch`，失败返回`EPOCH_CONFLICT`并重试。

### 7.3 半完成状态保证

- 任何跨模块流程在fs-meta-db侧都先写`Pending/Prepared`标记。
- 未完成对象不会直接变成`Committed`可见。
- 重启后继续执行`Pending`步骤，直到`Done`或回滚。

## 8. 流程图（绑定更新）

```mermaid
flowchart TD
    A[请求 bind_path] --> B[获取path写锁/租约校验]
    B --> C[写op_journal Prepared]
    C --> D[校验挂载互斥与inner-path唯一]
    D --> E[更新path_binding]
    E --> F[增量更新obj_ref_live]
    F --> G[写op_journal Done]
    G --> H[返回成功]
    D --> X[失败]
    X --> Y[写RollbackNeeded并恢复]
    Y --> Z[返回错误]
```

## 9. 测试友好设计

- 每个步骤支持`failpoint`（如`after_prepare`,`before_commit`）。
- 提供`recover_once()`测试入口，验证崩溃后重放结果。
- 提供并发冲突测试夹具：租约冲突、GC与激活冲突、同路径多写者冲突。
- 提供一致性断言：`path_binding`与`obj_ref_live`计数匹配。
