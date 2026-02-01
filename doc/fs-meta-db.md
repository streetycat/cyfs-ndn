# fs-meta-db 设计文档

## 1. 定位与边界

fs-meta-db 负责 path 到对象的强一致绑定与路径级元数据管理，强调严格单写、事务一致性、inner-path 解析、对象生命周期引用关系的维护。它不处理任何 Path 无关的对象访问能力，不提供 chunk/object 的物化与读取能力。

### 1.1 目标

1. Path 与对象的强一致绑定，严格单写。
2. 维护对象生命周期引用关系，支持僵尸对象查询与批量清理。
3. 支持 inner-path 最长匹配解析，确保访问路径的唯一性与无二义性。
4. 接口与实现分离，提供异步接口，支持后续替换分布式实现。
5. 只处理 Path 层语义与元数据，不处理对象本体/Chunk。

### 1.2 非目标

1. 不负责对象拉取、存储与校验。
2. 不提供 NamedObject/Chunk 的访问或解码逻辑。

## 2. 核心概念

1. path 绑定：path -> ObjId 的强一致绑定。
2. working/committed：path 处于写入工作态与提交态。
3. lease：严格单写的写租约。
4. inner-path：完整访问路径的后缀，由被绑定对象内部结构解析。
5. 挂载互斥：path 子树绑定与 DirObject 展开结果不可冲突。

## 3. 数据模型

> 示例为 SQLite 结构，字段与约束需在注释中说明语义，未来可替换为其他存储实现。

### 3.1 表结构

#### 3.1.1 path_binding

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| path | TEXT | PRIMARY KEY | 规范化后的 path，唯一。 |
| obj_id | TEXT | NOT NULL | 当前绑定的 ObjId。 |
| obj_type | TEXT | NOT NULL | file/dir 等对象类型。 |
| state | TEXT | NOT NULL | committed/working/working_closed。 |
| version | INTEGER | NOT NULL | 递增版本号，更新时 CAS。 |
| meta_id | TEXT | NULL | PathMetaObject 或元信息索引。 |
| updated_at | INTEGER | NOT NULL | 更新时间戳。 |

约束说明：
1. path 唯一，保证强一致绑定。
2. version 用于并发更新检测，避免写覆盖。

#### 3.1.2 path_lease

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| path | TEXT | PRIMARY KEY | 对应 path。 |
| session_id | TEXT | NOT NULL | 写会话 id。 |
| fence | INTEGER | NOT NULL | 单调递增 fence，避免旧租约复用。 |
| ttl_ms | INTEGER | NOT NULL | 过期时间窗口。 |
| expires_at | INTEGER | NOT NULL | 到期时间。 |

约束说明：
1. path 单写：path 仅允许存在一条有效 lease。
2. fence 必须递增，确保写租约的唯一性与防重放。

#### 3.1.3 path_children

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| parent_path | TEXT | NOT NULL | 父 path。 |
| child_name | TEXT | NOT NULL | 子项名称。 |
| child_path | TEXT | NOT NULL | 子 path。 |

约束说明：
1. (parent_path, child_name) 唯一，支持快速 list。
2. 用于 path 级枚举，不涉及对象内部结构。

#### 3.1.4 obj_ref

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| src_obj_id | TEXT | NOT NULL | 引用源 ObjId。 |
| dst_obj_id | TEXT | NOT NULL | 被引用 ObjId。 |
| ref_type | TEXT | NOT NULL | 子对象类型，如 dir->entry、file->chunklist。 |
| updated_at | INTEGER | NOT NULL | 更新时间戳。 |

约束说明：
1. (src_obj_id, dst_obj_id, ref_type) 唯一。
2. 维护对象间引用关系，用于生命周期判定。

#### 3.1.5 obj_refcount

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| obj_id | TEXT | PRIMARY KEY | 对象 id。 |
| ref_count | INTEGER | NOT NULL | 被引用计数。 |
| last_ref_at | INTEGER | NOT NULL | 最近引用更新时间。 |

约束说明：
1. ref_count 为 0 的对象可能为僵尸对象候选。
2. 仅用于生命周期查询与清理，不自动删除实体。

#### 3.1.6 txn_journal

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| txn_id | TEXT | PRIMARY KEY | 事务 id。 |
| stage | TEXT | NOT NULL | prepared/committed/rolled_back。 |
| payload | BLOB | NOT NULL | 事务上下文，用于恢复。 |
| updated_at | INTEGER | NOT NULL | 更新时间戳。 |

约束说明：
1. 用于崩溃恢复，支持幂等重试与回滚。

## 4. 关键接口

> 注意：此处为 fs-meta-db 自身接口，语义更贴合 path 元数据管理。对外 NamedDataMgr 接口见其文档。

### 4.1 Path 绑定与更新

1. `bind_path_file(path, obj_id, meta_opt)`
   - 绑定 path 到 FileObject。
   - 事务：检查挂载互斥、写入 path_binding、更新 path_children、更新 obj_ref。

2. `bind_path_dir(path, dir_obj_id, meta_opt)`
   - 绑定 path 到 DirObject。
   - 同上，且校验 DirObject 子树与已有 path 子绑定不冲突。

3. `update_path_binding(path, new_obj_id, new_type, meta_opt)`
   - 更新 path 绑定（用于发布更新）。
   - 事务：旧绑定引用清理、新绑定引用建立、版本递增。

4. `remove_path_binding(path)`
   - 删除 path 绑定。
   - 事务：删除 path_binding 与 path_children 记录，更新 obj_ref/obj_refcount。

5. `move_path_binding(old_path, new_path)`
   - 仅移动绑定，不复制实体。
   - 事务：更新 path_binding/path_children，并校验挂载互斥。

6. `copy_path_binding(src_path, target_path)`
   - 拷贝绑定（指向同一 ObjId）。
   - 事务：写入新 path_binding，更新 obj_refcount。

### 4.2 单写租约

1. `acquire_write_lease(path, session_id, ttl_ms) -> lease`
   - 严格单写：若存在有效 lease 返回冲突。
   - 成功返回新 lease（含 fence）。

2. `renew_write_lease(path, session_id, fence, ttl_ms)`
   - 校验 fence，延长 ttl。

3. `release_write_lease(path, session_id, fence)`
   - 释放租约，进入非 working 状态或 waiting 状态。

### 4.3 状态与枚举

1. `stat_path(path) -> PathStat`
   - 返回 path 的状态、obj_id、工作态等。

2. `list_path(path, pos, page_size) -> Vec<PathItem>`
   - 仅基于 path_children 枚举，不解析对象内部。

3. `resolve_path_with_inner(full_path) -> (root_path, inner_path, obj_id)`
   - 最长匹配：从 full_path 向上匹配绑定 path。
   - 返回 root_path 与 inner_path 分段。

### 4.4 引用与僵尸对象

1. `set_obj_refs(src_obj_id, refs: Vec<ObjId>)`
   - 更新对象引用集合，内部更新 obj_ref 与 obj_refcount。

2. `list_zombie_objids(limit, cursor) -> Vec<ObjId>`
   - 返回 ref_count=0 且不被 path 绑定的对象。

3. `mark_obj_erased(obj_id)`
   - 仅标记为已删除/驱逐，不影响 path 绑定。

### 4.5 高频复合接口

1. `bind_and_set_refs(path, obj_id, obj_type, refs, meta_opt)`
   - 事务性完成 path 绑定 + 引用更新，降低多次数据库往返。

2. `update_binding_and_release_lease(path, obj_id, obj_type, refs, lease)`
   - 事务性完成绑定更新与 lease 释放，适配 cacl 提交流程。

## 5. 一致性与恢复

### 5.1 崩溃恢复流程

1. 启动时扫描 txn_journal。
2. stage=prepared 的事务：根据 payload 进行补偿或回滚。
3. stage=committed 的事务：进行幂等重放。

### 5.2 半状态处理

1. working 状态 + lease 过期：标记为 aborted，允许重试或清理。
2. working_closed 未提交：允许恢复提交或回滚到旧版本。

## 6. inner-path 解析规则

1. 使用最长匹配策略，从 full_path 向上查找 path_binding。
2. root_path 为匹配到的 path，inner_path 为剩余路径段。
3. 若多个绑定候选，选择最深路径，避免歧义。

### 6.1 挂载互斥校验

1. 绑定 DirObject 时，校验该 path 下不存在显式子 path 绑定。
2. 若存在冲突子路径，则拒绝绑定。

## 7. 流程与状态图

### 7.1 绑定更新流程

```mermaid
flowchart TD
  A[开始] --> B[校验挂载互斥]
  B --> C[写入 path_binding]
  C --> D[更新 path_children]
  D --> E[更新 obj_ref/obj_refcount]
  E --> F[提交事务]
```

### 7.2 租约状态图

```mermaid
stateDiagram-v2
  [*] --> Idle
  Idle --> Leased: acquire_write_lease
  Leased --> Leased: renew_write_lease
  Leased --> Released: release_write_lease
  Leased --> Expired: ttl timeout
  Expired --> Idle
  Released --> Idle
```

### 7.3 inner-path 解析流程

```mermaid
flowchart TD
  A[输入 full_path] --> B[从 full_path 向上分段]
  B --> C{是否命中 path_binding}
  C -->|否| B
  C -->|是| D[返回 root_path+inner_path+obj_id]
```

## 8. 测试友好设计

1. txn_journal 支持注入失败点，用于模拟崩溃恢复。
2. 允许在 lease 更新与绑定更新间插入故障，验证恢复。
3. 提供接口验证 obj_refcount 的一致性。
