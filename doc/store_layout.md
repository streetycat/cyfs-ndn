# store_layout（placement）设计文档

## 1. 定位与边界

store_layout 负责将 ObjId/ChunkId 映射到物理存储目标，并提供 chunk 的读写接口。它不处理 path 绑定，也不持有对象索引。

## 2. 核心目标

1. 支持多种物理介质与扩展（本地磁盘/分布式节点）。
2. 统一 Reader/Writer 接口。
3. 写入使用 {ChunkId}.tmp -> {ChunkId}.final 原子提交。
4. 对同一 ChunkId 的写入操作只允许一个生效，其它等待。
5. 读支持 layout 版本回退最多 2 版。

## 3. 数据模型

### 3.1 store_target

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| store_id | TEXT | PRIMARY KEY | 目标存储 id。 |
| root_path | TEXT | NOT NULL | 本地目录或远端地址。 |
| capacity | INTEGER | NOT NULL | 容量。 |
| state | TEXT | NOT NULL | online/offline/readonly。 |
| updated_at | INTEGER | NOT NULL | 更新时间。 |

### 3.2 layout_epoch

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| epoch | INTEGER | PRIMARY KEY | 版本号。 |
| config | BLOB | NOT NULL | selector 配置。 |
| created_at | INTEGER | NOT NULL | 创建时间。 |

## 4. 关键接口

### 4.1 选择与路径

1. `select_targets(obj_id_or_chunk_id, replica) -> Vec<store_id>`
   - 根据当前 epoch 选择目标列表。

2. `get_chunk_path(chunk_id, store_id) -> String`
   - 返回 final 路径。

3. `get_chunk_tmp_path(chunk_id, store_id) -> String`
   - 返回 tmp 路径。

### 4.2 Reader/Writer

1. `open_chunk_reader(chunk_id) -> Reader`
   - 当前 epoch 读失败时回退到 epoch-1/epoch-2。

2. `open_chunk_writer(chunk_id) -> Writer`
   - 以 {chunk}.tmp 写入。

3. `commit_chunk_write(chunk_id, store_id)`
   - 校验完成后 rename 为 {chunk}.final。

### 4.3 并发控制

1. `acquire_chunk_write_lock(chunk_id) -> Guard`
   - 同一 chunk_id 写入只允许一个生效。

2. `wait_chunk_write(chunk_id)`
   - 等待已有写入完成。

## 5. 一致性与恢复

1. tmp 文件在重启后扫描并清理或尝试恢复。
2. writing 状态与 named_store 的 chunk_index 必须一致。
3. 若 commit 失败，保留 tmp 并记录可重试任务。

## 6. 流程与状态图

### 6.1 Chunk 写入流程

```mermaid
flowchart TD
  A[acquire_chunk_write_lock] --> B[open_chunk_writer]
  B --> C[写入 tmp]
  C --> D[校验 sha256]
  D --> E[rename tmp->final]
  E --> F[释放写锁]
```

### 6.2 Reader 回退流程

```mermaid
flowchart TD
  A[select_targets epoch=current] --> B{命中?}
  B -->|是| C[打开 reader]
  B -->|否| D[epoch-1]
  D --> E{命中?}
  E -->|否| F[epoch-2]
  E -->|是| C
  F --> G{命中?}
  G -->|是| C
  G -->|否| H[NOT_FOUND]
```

## 7. 测试友好设计

1. 可注入写锁竞争，验证等待逻辑。
2. 可注入 tmp rename 失败，验证恢复流程。
