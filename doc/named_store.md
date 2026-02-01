# named_store 设计文档

## 1. 定位与边界

named_store 负责 NamedObject、Chunk、Link 的存储实体信息与索引管理。Chunk 实体在 store_layout 管理的物理介质中存储；NamedObject 与 Link 存在数据库中。该模块不处理 path 绑定，不处理 inner-path 解析。

## 2. 核心目标

1. 保存 NamedObject/Chunk/Link 的索引与状态。
2. 统一接口，支持更换存储方案。
3. 支持 Link 的反向索引查询。

## 3. 数据模型

### 3.1 表结构

#### 3.1.1 object_index

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| obj_id | TEXT | PRIMARY KEY | 对象 id。 |
| obj_type | TEXT | NOT NULL | 对象类型。 |
| body_state | TEXT | NOT NULL | absent/pulling/complete。 |
| size | INTEGER | NOT NULL | 对象大小。 |
| created_at | INTEGER | NOT NULL | 创建时间。 |

#### 3.1.2 object_body

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| obj_id | TEXT | PRIMARY KEY | 对象 id。 |
| body | BLOB | NOT NULL | 对象编码数据（小对象）。 |

注：大对象可存引用或分片信息，避免大 BLOB。

#### 3.1.3 chunk_index

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| chunk_id | TEXT | PRIMARY KEY | ChunkId。 |
| state | TEXT | NOT NULL | absent/writing/complete/link。 |
| size | INTEGER | NOT NULL | chunk 大小。 |
| store_id | TEXT | NULL | 物理存储 target。 |
| updated_at | INTEGER | NOT NULL | 更新时间。 |

#### 3.1.4 link

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| chunk_id | TEXT | PRIMARY KEY | 被链接的 ChunkId。 |
| link_type | TEXT | NOT NULL | same_as/part_of/external_file。 |
| link_target | TEXT | NOT NULL | 目标 ChunkId 或外部文件路径。 |
| range_start | INTEGER | NULL | 外部文件或 part_of 起始。 |
| range_len | INTEGER | NULL | 长度。 |
| qcid | TEXT | NULL | 外部文件快速校验 id。 |

#### 3.1.5 link_reverse

| 字段 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| link_target | TEXT | NOT NULL | 目标 ChunkId 或外部路径。 |
| chunk_id | TEXT | NOT NULL | 反向引用的 ChunkId。 |
| link_type | TEXT | NOT NULL | same_as/part_of/external_file。 |

## 4. 关键接口

### 4.1 对象索引

1. `put_object(obj_id, obj_body, obj_type, size)`
   - 写入对象索引与 body。

2. `get_object(obj_id) -> NamedObject`
   - 获取对象元数据与 body。

3. `set_object_state(obj_id, state)`
   - 更新对象物化状态。

### 4.2 Chunk 索引

1. `mark_chunk_writing(chunk_id, size, store_id)`
   - 标记 chunk 进入 writing。

2. `mark_chunk_complete(chunk_id)`
   - 写入完成。

3. `get_chunk_state(chunk_id) -> ChunkState`
   - 查询 chunk 状态。

### 4.3 Link 管理

1. `put_link(chunk_id, link_type, link_target, range_opt, qcid_opt)`
   - 保存 link 关系并写入反向索引。

2. `get_link(chunk_id) -> Link`
   - 获取 link 信息。

3. `list_linked_by_target(link_target, link_type) -> Vec<ChunkId>`
   - 反向查询。

### 4.4 复合接口

1. `put_object_with_chunks(obj_id, obj_body, chunks)`
   - 事务性写入对象与其 chunk 索引，减少多次数据库操作。

## 5. 一致性与恢复

1. chunk_index 与 store_layout 写入需保持一致：
   - writing -> complete 的状态转换与物理文件 rename 必须在可恢复流程中。
2. 对象 body 与 chunk list 写入应在同一事务内。

## 6. 流程与状态图

### 6.1 Chunk 状态流转

```mermaid
stateDiagram-v2
  [*] --> Absent
  Absent --> Writing: mark_chunk_writing
  Writing --> Complete: mark_chunk_complete
  Absent --> Link: put_link
  Link --> [*]
  Complete --> [*]
```

### 6.2 对象写入流程

```mermaid
flowchart TD
  A[解析对象] --> B[写入 object_index/body]
  B --> C[写入 chunk_index]
  C --> D[提交事务]
```

## 7. 测试友好设计

1. 支持模拟 writing->complete 中断，恢复后重试。
2. 支持模拟 link 反向索引缺失，验证一致性修复。
