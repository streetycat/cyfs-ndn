# fs_meta_db 测试用例规划

本文档基于更新后的 `doc/fs_meta_db.md`，重新规划 fs_meta_db 的测试用例，覆盖新增接口 `resolve_mount` 与 `list_resolved_children` 以及相关一致性约束。所有用例均以“仅操作元数据，不触达对象实体存储”为前提。

## 1. 测试范围

- path 绑定与目录/文件元数据维护
- 写会话 lease/fence 与状态迁移
- 挂载互斥与路径规范化
- 事务内引用计数与 path_refset 强一致
- resolve_mount 与 list_resolved_children 行为
- GC 列举与清理逻辑
- 错误码与并发约束

## 2. 测试环境与前置条件

- 单机 SQLite 实现
- 可注入对象库快照（用于可达集合计算）
- 可注入 resolve_mount 的挂载点解析（若实现依赖外部组件）
- 时间可控（支持模拟 lease 过期）
- NamedDataMgr 遍历接口可被 stub/mock
- 默认命名空间独立，测试用例互不影响

## 3. 约定与测试数据

- 规范化路径：以 `/` 开头、无重复分隔符、无尾部 `/`、不含 `..`
- ObjId 约定：
  - 文件对象：`F1`, `F2`, `F3`
  - 目录对象：`D1`, `D2`
- 目录对象快照（用于可达集合）：
  - `D1` 直接包含 `F1`, `F2`
  - `D2` 直接包含 `F2`, `F3`
- path_refset 规则：direct + indirect 全量记录
- 引用计数以 obj_refcount 表为准

## 4. 用例分组规划

### 4.1 路径规范化与非法路径

- 规范化成功：`/a//b/` -> `/a/b`
- 根路径：`/` 保持根路径语义
- 空路径、包含 `..`、包含 `.`：返回 `INVALID_PATH`
- 多层重复分隔符：规范化后仍保持等价路径

### 4.2 绑定与解绑

- `bind_file` 成功：写入 paths + path_refset + refcount
- `bind_dir` 成功：direct + indirect 写入 path_refset 与 refcount
- 覆盖式绑定：先减旧集合，再加新集合
- `unbind_path`：删除 paths/writing/path_refset 并减计数
- 绑定 writing 路径：返回 `PATH_BUSY`

### 4.3 rename/copy/list

- `rename_path` 仅改键，refcount 不变
- `rename_path` 源不存在：返回 `PATH_NOT_FOUND`
- `rename_path` 目标已存在：返回 `PATH_ALREADY_EXISTS`
- `copy_path` 增加 refcount
- `copy_path` 源不存在：返回 `PATH_NOT_FOUND`
- `copy_path` 源为 writing：返回 `PATH_BUSY`
- `copy_path` 目标已存在：返回 `PATH_ALREADY_EXISTS`
- `list_children` 分页：边界页与空页
- `list_children` 仅返回直接子项（不含孙级）
- `list_children` 根路径 `/` 的分页行为

### 4.4 挂载互斥

- 已有子路径绑定时禁止父目录对象绑定
- 父目录对象绑定时禁止子路径绑定
- rename/copy 目标触发互斥校验
- 多级祖先/子孙路径冲突

### 4.5 写会话与状态迁移

- `reserve_write` 正常创建 writing + lease
- `reserve_write` 重入冲突返回 `PATH_BUSY`
- `reserve_write` 路径已存在返回 `PATH_ALREADY_EXISTS`
- `seal_write` 仅允许匹配 lease/fence/session
- `commit_binding` 仅在 seal 后成功
- `commit_binding` 未 seal 返回 `WRITE_NOT_SEALED`
- `commit_binding` fence 旧值拒绝
- `commit_binding` session 不匹配拒绝
- `commit_binding` 写入 refcount + path_refset 后清理 writing
- `unbind_path` 在 writing 时清理 writing 记录

### 4.6 状态与查询

- `get_path_status`：bound/writing/missing
- bound 返回 obj_id，writing 返回 lease

### 4.7 resolve_mount（路径分界）

- 路径本身 bound：mount_path=path，tail_path 为空
- 祖先 bound：mount_path=最近祖先，tail_path=剩余相对路径
- 不存在 bound 前缀：返回 `PATH_NOT_FOUND`
- 仅存在 writing 前缀：仍返回 `PATH_NOT_FOUND`

### 4.8 list_resolved_children（inner_path 友好列表）

- path 为 bound DirObject：返回 inner_path 子项列表
- path 为 writing：返回 `PATH_BUSY`
- path 非 bound 且存在显式子绑定：返回显式子绑定列表
- 无显式子绑定：resolve_mount 后返回 inner_path 子项列表
- 同时存在显式子绑定与 inner_path 子项：应返回异常或错误（数据破坏场景）
- 分页行为：pos/page_size 边界
- inner_path 列表只影响返回 children，不改变 mount 解析结果

### 4.9 引用计数与 path_refset 强一致

- bind/commit 覆盖式绑定：`S_old` -1, `S_new` +1
- 新旧可达集合部分重叠：计数仅调整差集
- unbind：删除 path_refset，refcount -1
- copy：按 `S_new` 增量
- rename：refcount 不变
- 快照解析失败：拒绝更新（事务回滚）

### 4.10 GC

- `gc_list_zero_refs` 分页
- `gc_sweep_zero_refs` 仅处理 0 引用
- path_refset 中仍可达对象不应被删除
- 删除失败时事务回滚（若 deleter 失败）

### 4.11 错误码与并发约束

- `PATH_NOT_FOUND`：不存在 path
- `PATH_BUSY`：写会话冲突
- `LEASE_CONFLICT`：session/fence 不匹配
- `MOUNT_CONFLICT`：挂载互斥冲突
- `INVALID_PATH`：非法路径

## 5. 覆盖矩阵（接口到用例）

- `bind_file`：4.1, 4.2, 4.4, 4.9
- `bind_dir`：4.2, 4.4, 4.9
- `unbind_path`：4.2, 4.5, 4.9, 4.11
- `rename_path`：4.3, 4.4
- `copy_path`：4.3, 4.4, 4.9
- `list_children`：4.3
- `list_resolved_children`：4.8
- `get_path_status`：4.6
- `resolve_mount`：4.7
- `reserve_write`：4.5, 4.11
- `seal_write`：4.5, 4.11
- `commit_binding`：4.5, 4.9, 4.11
- `gc_list_zero_refs`：4.10
- `gc_sweep_zero_refs`：4.10

## 6. 说明

- 若实现中错误码细分不同，可按等价错误类型映射。
- 所有状态与引用计数更新必须在单事务内完成。
- 只验证 fs_meta_db 的原子性与一致性，不验证对象库实际写入。
