# NamedDataMgr 设计文档

## 1. 定位与边界

NamedDataMgr 统一整合 fs-meta-db、file_buffer、named_store、store_layout，向外提供 NDN 的主要接口。它负责跨模块一致性流程设计与恢复策略。

## 2. 设计目标

1. 统一对外接口（path 与 objid）。
2. 严格单写与强一致更新。
3. 跨模块一致性保障与可恢复流程。
4. 测试友好，支持故障注入。

## 3. 对外接口

> 接口语义参考 named_mgr.md 的 fs-meta-db API 章节，但 NamedDataMgr 对外暴露为完整能力。

### 3.1 Path 相关

1. `add_file(path, obj_id)`
2. `add_dir(path, dir_obj_id)`
3. `delete(path)`
4. `move_path(old_path, new_path)`
5. `copy_path(src_path, target_path)`
6. `list(path, pos, page_size)`
7. `stat(path) -> PathStat`
8. `open_reader(path) -> Reader`

### 3.2 ObjId 相关

1. `open_reader_by_id(obj_id) -> Reader`
2. `get_object(obj_id) -> NamedObject`
3. `stat_by_objid(obj_id) -> ObjStat`
4. `pull_by_objid(obj_id, remote_ctx)`
5. `erase_obj_by_id(obj_id)`

### 3.3 写入相关

1. `create_dir(path)`
2. `create_file(path, expect_size) -> FileBuffer`
3. `append(path, data)`
4. `flush(file_buffer)`
5. `close_file(file_buffer)`
6. `cacl_name(path)`
7. `snapshot(src, target)`

## 4. 跨模块一致性设计

### 4.1 总体原则

1. 关键流程使用事务与幂等重试。
2. 各模块在写入时记录状态，支持重启恢复。
3. 对象创建、更新、删除均保证全局一致或可恢复。

### 4.2 创建流程保证

1. 写入 file_buffer 成功后才对象化。
2. 对象化完成后才更新 path 绑定。
3. 若对象化失败，保留 working 状态，允许重试。

### 4.3 更新流程保证

1. 更新 path 绑定前，旧对象仍可读。
2. 更新失败可回滚到旧绑定或重试。

### 4.4 删除流程保证

1. delete(path) 只删除绑定，不自动删除对象实体。
2. 僵尸对象通过 fs-meta-db 的 obj_refcount 识别。
3. erase_obj_by_id 仅清除本地实体。

## 5. 一致性恢复机制

1. fs-meta-db 的 txn_journal 提供事务恢复。
2. file_buffer 在重启时恢复 working 状态与下载任务。
3. named_store 与 store_layout 一致性通过 chunk 状态与 tmp 文件扫描恢复。

## 6. 复合接口与事务优化

1. `create_file` 内部复合调用：
   - fs-meta-db.acquire_write_lease + file_buffer.open_file_buffer
2. `cacl_name` 内部复合调用：
   - file_buffer.close + store_layout.write_chunks + named_store.put_object + fs-meta-db.update_binding

## 7. 流程与状态图

### 7.1 文件写入与提交流程

```mermaid
flowchart TD
  A[create_file] --> B[append/flush]
  B --> C[close_file]
  C --> D[cacl_name]
  D --> E[write chunks]
  E --> F[put object]
  F --> G[update path binding]
```

### 7.2 拉取与物化流程

```mermaid
flowchart TD
  A[pull/path or objid] --> B[file_buffer.pull_missing_chunks]
  B --> C[store_layout.commit]
  C --> D[named_store.mark_complete]
  D --> E[stat 可见 complete]
```

## 8. 测试友好设计

1. 可在 cacl_name 各阶段插入故障点。
2. 可模拟 store_layout rename 失败，验证恢复流程。
3. 支持对 obj_refcount 与 path_binding 的一致性校验。
