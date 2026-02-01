# file_buffer（buffer service）设计文档

## 1. 定位与边界

file_buffer 是文件写入与缓存的工作态服务，以 Chunk 为单位组织与传输数据，提供断点续传与目录缓存能力。它不负责对象的 path 绑定，也不负责最终对象化与提交。

### 1.1 目标

1. 以 Chunk 为单位拉取与缓存文件数据。
2. 支持文件级断点续传（不支持 chunk 内部断点）。
3. 已存在 Chunk 不重复下载。
4. 仅 pull 模式，禁止 push。
5. 文件所有 Chunk 完成后可计算 ObjId 校验。
6. 支持单 Chunk 文件与内联 content 的极短数据。
7. 同时处理目录缓存。

## 2. 核心概念

1. buffer：一个文件的 Chunk 列表或内联内容的工作态载体。
2. buffer_session：与严格单写租约对应的会话。
3. buffer_dir：目录缓存，保存目录结构与子项索引。

## 3. 数据模型

### 3.1 表结构

#### 3.1.1 buffer_file

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| path | TEXT | PRIMARY KEY | 对应 path。 |
| session_id | TEXT | NOT NULL | 写会话 id。 |
| state | TEXT | NOT NULL | working/closed/aborted。 |
| expect_size | INTEGER | NOT NULL | 预期文件大小。 |
| chunk_count | INTEGER | NOT NULL | 总 chunk 数。 |
| inline_content | BLOB | NULL | 极短数据内联存储。 |
| updated_at | INTEGER | NOT NULL | 更新时间戳。 |

#### 3.1.2 buffer_chunk

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| path | TEXT | NOT NULL | 所属 path。 |
| chunk_id | TEXT | NOT NULL | ChunkId。 |
| idx | INTEGER | NOT NULL | chunk 序号。 |
| size | INTEGER | NOT NULL | chunk 大小。 |
| state | TEXT | NOT NULL | missing/downloading/ready。 |
| updated_at | INTEGER | NOT NULL | 更新时间戳。 |

约束说明：
1. (path, idx) 唯一，确保顺序确定。
2. 同一 ChunkId 可被多个 buffer 引用。

#### 3.1.3 buffer_dir

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| path | TEXT | PRIMARY KEY | 目录 path。 |
| session_id | TEXT | NULL | 可选写会话。 |
| state | TEXT | NOT NULL | cached/refreshing。 |
| updated_at | INTEGER | NOT NULL | 更新时间戳。 |

#### 3.1.4 buffer_dir_item

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| path | TEXT | NOT NULL | 目录 path。 |
| name | TEXT | NOT NULL | 子项名称。 |
| obj_id | TEXT | NOT NULL | 子项 ObjId。 |
| obj_type | TEXT | NOT NULL | file/dir。 |
| updated_at | INTEGER | NOT NULL | 更新时间戳。 |

## 4. 关键接口

### 4.1 文件缓冲

1. `open_file_buffer(path, session_id, expect_size) -> BufferHandle`
   - 创建或恢复 working buffer，要求已有 lease。

2. `append_buffer(path, data) -> (offset, size)`
   - 仅对工作态文件追加。

3. `set_chunk_list(path, chunks)`
   - 写入目标 Chunk 列表（来源于对象解析或远端）。

4. `pull_missing_chunks(path, remote_ctx)`
   - 拉取缺失 Chunk，已存在 Chunk 跳过。

5. `flush_buffer(path)`
   - 确保工作态缓存落盘。

6. `close_file_buffer(path)`
   - 关闭 buffer，进入 closed，等待对象化。

### 4.2 目录缓存

1. `cache_dir(path, dir_obj_id)`
   - 拉取目录结构并缓存。

2. `list_cached_dir(path, pos, page_size)`
   - 枚举目录缓存。

### 4.3 复合接口

1. `open_and_prepare_buffer(path, session_id, expect_size, chunklist_opt)`
   - 事务性创建 buffer + 记录 chunklist，提高效率。

## 5. 一致性与恢复

1. buffer_file 与 buffer_chunk 状态变更必须在事务内。
2. 崩溃恢复时，若 buffer_file=working 且 session 不存在，则标记 aborted。
3. 对下载中的 chunk，重启后可回退到 missing 并重试。

## 6. 流程与状态图

### 6.1 文件 buffer 生命周期

```mermaid
stateDiagram-v2
  [*] --> Working
  Working --> Closed: close_file_buffer
  Working --> Aborted: lease_expired/crash
  Closed --> Committing: cacl_name
  Committing --> [*]
  Aborted --> [*]
```

### 6.2 chunk 拉取流程

```mermaid
flowchart TD
  A[set_chunk_list] --> B[检查本地已有 Chunk]
  B --> C[缺失 Chunk 进入下载]
  C --> D[下载完成写入 store_layout]
  D --> E[标记 ready]
  E --> F{是否全部完成}
  F -->|是| G[可计算 ObjId 校验]
```

## 7. 测试友好设计

1. 允许注入下载失败与中断，验证恢复逻辑。
2. 允许在 close_file_buffer 与 cacl_name 之间插入故障，测试半状态恢复。
