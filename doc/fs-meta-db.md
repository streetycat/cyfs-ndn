# fs-meta-db 设计文档

## 1. 模块目标与边界

### 1.1 目标

`fs-meta-db` 负责 **Path 命名空间** 与 **对象引用关系** 的强一致管理：

1. 提供 `path -> ObjId` 的强一致绑定（严格单写）。
2. 保存文件/目录级 `meta`，支持版本化扩展。
3. 维护对象生命周期引用计数（直接绑定 + 间接子对象）。
4. 提供 `inner-path` 最长匹配解析与目录枚举能力。
5. 仅管理 Path 相关元数据，不承担对象内容存储。

### 1.2 非目标

1. 不保存 `NamedObject/Chunk` 实体内容。
2. 不直接执行跨节点网络传输。
3. 不自动删除业务对象，仅提供僵尸对象查询/批量删除候选接口。

### 1.3 关键约束

1. 同一路径任意时刻仅一个写会话（`lease + fence`）。
2. 路径绑定变更必须与引用关系变更同事务提交。
3. 异常终止后可恢复到一致状态（通过 WAL + 操作日志 + 补偿任务）。

---

## 2. 数据模型（SQLite v1，可迁移）

> 说明：表结构采用“稳定主键 + 可扩展字段（json/ext/version）”策略，保证向后兼容。

### 2.1 `path_entry`（路径绑定主表）

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `path_id` | INTEGER | PK AUTOINCREMENT | 内部主键 |
| `ndm_id` | TEXT | NOT NULL | 命名空间实例 |
| `path_norm` | TEXT | NOT NULL | 规范化路径（唯一） |
| `entry_type` | INTEGER | NOT NULL CHECK IN (1,2) | 1=file,2=dir |
| `state` | INTEGER | NOT NULL CHECK IN (0,1,2,3) | 0=committed,1=working_open,2=working_closed,3=deleting |
| `obj_id` | TEXT | NULL | committed 对象 ID |
| `working_id` | TEXT | NULL | working buffer 对应临时对象/会话 ID |
| `meta_ver` | INTEGER | NOT NULL DEFAULT 1 | 元数据版本号 |
| `meta_blob` | BLOB | NULL | 扩展元数据（serde） |
| `fence` | INTEGER | NOT NULL DEFAULT 0 | 单调递增写栅栏 |
| `updated_at` | INTEGER | NOT NULL | 更新时间（unix ms） |
| `created_at` | INTEGER | NOT NULL | 创建时间（unix ms） |

约束与索引：

1. `UNIQUE(ndm_id, path_norm)`：同命名空间路径唯一。
2. `CHECK((state=0 AND obj_id IS NOT NULL) OR (state<>0))`：committed 必须有对象。
3. 索引 `idx_path_entry_obj(ndm_id, obj_id)`：按对象反查路径。

### 2.2 `path_lease`（严格单写租约）

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `ndm_id` | TEXT | PK(part) | 命名空间 |
| `path_norm` | TEXT | PK(part) | 路径 |
| `session_id` | TEXT | NOT NULL | 写会话 |
| `fence` | INTEGER | NOT NULL | 对应 path 当前写代号 |
| `lease_ttl_ms` | INTEGER | NOT NULL | TTL |
| `lease_expire_at` | INTEGER | NOT NULL | 过期时刻 |
| `owner_node` | TEXT | NULL | 可选，来源节点 |

约束：

1. `PRIMARY KEY(ndm_id, path_norm)`：一路径仅一个 lease。
2. 获取 lease 必须原子比较 `fence`（CAS）。

### 2.3 `obj_ref`（对象引用图：可达性）

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `ndm_id` | TEXT | PK(part) | 命名空间 |
| `from_obj` | TEXT | PK(part) | 上级对象 |
| `to_obj` | TEXT | PK(part) | 子对象/间接对象 |
| `ref_kind` | INTEGER | NOT NULL CHECK IN (1,2,3) | 1=direct_bind,2=dir_child,3=file_content |
| `is_live` | INTEGER | NOT NULL DEFAULT 1 | 是否存活 |
| `op_seq` | INTEGER | NOT NULL | 变更序号 |

索引：

1. `idx_obj_ref_to(ndm_id, to_obj, is_live)`：查谁引用了该对象。
2. `idx_obj_ref_from(ndm_id, from_obj)`：展开子引用。

### 2.4 `obj_liveness`（对象存活聚合）

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `ndm_id` | TEXT | PK(part) | 命名空间 |
| `obj_id` | TEXT | PK(part) | 对象 ID |
| `direct_ref_count` | INTEGER | NOT NULL DEFAULT 0 | path 直接绑定引用数 |
| `transitive_ref_count` | INTEGER | NOT NULL DEFAULT 0 | 间接引用数 |
| `live_state` | INTEGER | NOT NULL CHECK IN (0,1,2) | 0=dead,1=live,2=pending_recalc |
| `last_touch_op` | INTEGER | NOT NULL | 最后更新 op 序号 |

### 2.5 `op_journal`（恢复日志）

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `op_id` | TEXT | PK | 操作唯一 ID（UUID） |
| `ndm_id` | TEXT | NOT NULL | 命名空间 |
| `op_type` | TEXT | NOT NULL | bind/unbind/move/calc_commit/delete... |
| `target_key` | TEXT | NOT NULL | 主目标（path 或 obj） |
| `phase` | INTEGER | NOT NULL CHECK IN (0,1,2,3,4) | 0=prepared,1=meta_done,2=store_done,3=finalizing,4=done |
| `payload` | BLOB | NOT NULL | 参数快照（可重放） |
| `error_code` | TEXT | NULL | 失败码 |
| `retry_after` | INTEGER | NULL | 下次重试时间 |
| `created_at` | INTEGER | NOT NULL | 创建时间 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

约束：

1. `UNIQUE(ndm_id, op_type, target_key, phase) WHERE phase < 4` 用于去重幂等。
2. 所有跨模块流程先插入 `prepared`，完成后置 `done`。

### 2.6 `inner_path_index`（可选缓存）

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `ndm_id` | TEXT | PK(part) | 命名空间 |
| `root_path` | TEXT | PK(part) | 根路径 |
| `inner_seg` | TEXT | PK(part) | inner-path 相对段 |
| `target_obj` | TEXT | NOT NULL | 命中的子对象 |
| `target_type` | INTEGER | NOT NULL | file/dir/chunklist/field |
| `gen` | INTEGER | NOT NULL | 与 root obj 版本关联 |

用途：高频 `list + open_reader` 组合加速；失效时可重建。

---

## 3. Rust 接口（异步 + 实现解耦）

```rust
pub trait FsMetaDb: Send + Sync {
    // 复合事务：绑定 path + 更新引用图（高频组合）
    async fn bind_path_with_refs(&self, req: BindPathReq) -> Result<BindPathResp>;

    // 复合事务：解绑 path + 递减引用图
    async fn unbind_path_with_refs(&self, req: UnbindPathReq) -> Result<UnbindPathResp>;

    async fn move_path_atomic(&self, req: MovePathReq) -> Result<()>;
    async fn copy_path_atomic(&self, req: CopyPathReq) -> Result<()>;

    async fn acquire_write_lease(&self, req: AcquireLeaseReq) -> Result<LeaseToken>;
    async fn renew_write_lease(&self, token: LeaseToken, ttl_ms: u64) -> Result<LeaseToken>;
    async fn release_write_lease(&self, token: LeaseToken) -> Result<()>;

    // 最长匹配：返回 root_path + inner_path + root_obj
    async fn resolve_path_longest_prefix(&self, req: ResolvePathReq) -> Result<ResolvedPath>;

    // 在 path + inner-path 视角枚举
    async fn list_children(&self, req: ListReq) -> Result<ListResp>;

    async fn stat_path(&self, req: StatPathReq) -> Result<PathStat>;
    async fn stat_obj_refs(&self, req: StatObjRefReq) -> Result<ObjRefStat>;

    // 查询僵尸对象（未引用），支持分页与批处理删除候选
    async fn list_zombie_objs(&self, req: ListZombieReq) -> Result<ListZombieResp>;
    async fn mark_zombies_for_purge(&self, req: MarkZombieReq) -> Result<MarkZombieResp>;

    // 恢复与巡检
    async fn scan_incomplete_ops(&self, limit: u32) -> Result<Vec<OpJournalEntry>>;
    async fn resume_op(&self, op_id: &str) -> Result<()>;
}
```

接口命名与 `named_mgr.md` 第 7 节区别：该节是对外统一 API，本模块仅保留 path 元数据相关能力。

---

## 4. 核心流程

### 4.1 `bind_path_with_refs` 事务流程

```mermaid
flowchart TD
    A[开始: 请求绑定 path->obj] --> B[校验挂载互斥/路径规范化]
    B --> C[写 op_journal prepared]
    C --> D[BEGIN IMMEDIATE]
    D --> E[更新 path_entry]
    E --> F[展开对象子引用并写 obj_ref]
    F --> G[更新 obj_liveness 聚合计数]
    G --> H[COMMIT]
    H --> I[op_journal phase=meta_done]
    I --> J[通知 NamedDataMgr 执行后续物化/状态]
    J --> K[op_journal done]
```

### 4.2 最长匹配 + inner-path 解析

```mermaid
flowchart TD
    A[输入完整路径] --> B[按分段从长到短回退查 path_entry]
    B --> C{找到 committed 根 path?}
    C -- 否 --> D[返回 NOT_FOUND]
    C -- 是 --> E[root_path = 命中路径]
    E --> F[inner_path = 剩余段]
    F --> G[返回 root_obj + inner_path]
```

### 4.3 删除与僵尸对象处理

```mermaid
flowchart TD
    A[delete path] --> B[写 prepared]
    B --> C[事务删除 path_entry]
    C --> D[递减 obj_ref/obj_liveness]
    D --> E[提交并置 meta_done]
    E --> F[list_zombie_objs 可见 dead 对象]
    F --> G[由应用触发 purge]
```

---

## 5. 状态机

### 5.1 路径条目状态

```mermaid
stateDiagram-v2
    [*] --> committed
    committed --> working_open: create_file + lease
    working_open --> working_closed: close_file
    working_closed --> committed: cacl_name commit
    committed --> deleting: delete begin
    deleting --> [*]: delete committed
    working_open --> committed: abort/recover rollback
```

### 5.2 操作日志状态

```mermaid
stateDiagram-v2
    [*] --> prepared
    prepared --> meta_done
    meta_done --> store_done
    store_done --> finalizing
    finalizing --> done
    prepared --> prepared: retry
    meta_done --> meta_done: retry
```

---

## 6. 一致性与恢复设计

### 6.1 跨模块一致性策略（与 file_buffer/named_store/store_layout 协同）

1. 采用 `op_journal + phase` 的 Saga 语义，不依赖进程内异常捕获。
2. `phase < done` 视为半完成状态，重启后后台扫描恢复。
3. `fence` 防并发串改，后续请求若 `fence` 落后则阻塞/失败为 `LEASE_CONFLICT`。
4. 对象更新采用“新对象构建完成后切换 path 指针”的原子发布，避免读到半对象。

### 6.2 失败场景应对

1. **创建失败**：回滚 `path_entry(working)` 与 `lease`，保留日志重试线索。
2. **更新中断**：若未切换 committed 指针则读旧对象；切换后按新对象继续恢复。
3. **删除中断**：标记 `deleting`，恢复任务继续清理引用；最终可重试到收敛。

### 6.3 冲突管理

1. 同一路径：以 `lease + fence` 串行化。
2. 同一对象并发“激活 vs 清理”：
   - 清理前检查 `obj_liveness.live_state` 与 `last_touch_op`。
   - 若存在更新中的 `op_journal`，清理任务延期。

---

## 7. 测试友好设计

1. 注入式故障点：`before_commit`, `after_commit_before_phase_update`, `before_ref_update`。
2. 所有接口支持 `RequestId`，便于重放与幂等验证。
3. 提供 `scan_incomplete_ops + resume_op` 以编写崩溃恢复测试。
4. 支持时钟注入（测试 lease 过期、重试退避）。

---

## 8. 兼容性与演进

1. `meta_blob` 使用版本化编码（`meta_ver`）。
2. `entry_type/state/ref_kind` 保留枚举扩展值。
3. DB schema 使用增量迁移（`schema_version` 表记录）。
4. 未来分布式后端（klog+Raft）保持同 trait，不改变上层调用。
