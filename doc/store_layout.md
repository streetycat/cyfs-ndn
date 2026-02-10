# store_layout（placement）设计文档

## 1. 模块定位

`store_layout`负责对象内容的物理落位与读写通道抽象：

- 按`ChunkId/ObjId`映射到具体`store target`。
- 管理本地磁盘（v1）与未来分布式介质（v2+）统一接口。
- 提供`ChunkId`级`Reader/Writer`能力。
- 保证同`ChunkId`同一时刻仅一个写流程真实执行，其他并发写等待其结果。

## 2. 核心规则

- 临时写入：`{ChunkId}.tmp`。
- 成功提交：原子重命名为`{ChunkId}.final`。
- 同`ChunkId`从不同节点`pull`视为同一数据实体（内容寻址去重）。
- 读路径支持layout回退：`epoch(current, current-1, current-2)`。

## 3. 抽象接口

```rust
#[async_trait]
pub trait StoreLayout {
    async fn locate_for_write(&self, key: ContentId) -> Result<WritePlacement>;
    async fn locate_for_read(&self, key: ContentId) -> Result<ReadPlacementSet>;

    async fn open_chunk_writer(&self, req: OpenChunkWriterReq) -> Result<ChunkWriter>; // 写tmp
    async fn finalize_chunk_write(&self, req: FinalizeChunkReq) -> Result<FinalizeChunkResp>; // rename tmp->final
    async fn abort_chunk_write(&self, req: AbortChunkWriteReq) -> Result<()>;

    async fn open_chunk_reader(&self, req: OpenChunkReaderReq) -> Result<ChunkReader>;
    async fn stat_chunk_file(&self, req: StatChunkReq) -> Result<ChunkFileStat>;

    async fn acquire_chunk_write_gate(&self, chunk_id: &ChunkId) -> Result<WriteGateToken>;
    async fn wait_chunk_write_gate(&self, chunk_id: &ChunkId) -> Result<WriteGateResult>;
}
```

## 4. 元数据与索引

### 4.1 `layout_target`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `store_id` | TEXT | PK | 目标存储单元 |
| `backend_type` | TEXT | NOT NULL | local_fs / remote_node / s3... |
| `root_path` | TEXT | NOT NULL | 根路径或endpoint |
| `capacity_bytes` | INTEGER | NOT NULL | 容量 |
| `free_bytes` | INTEGER | NOT NULL | 可用空间 |
| `state` | INTEGER | NOT NULL | 1=Online,2=Readonly,3=Offline |

### 4.2 `chunk_write_gate`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `chunk_id` | TEXT | PK | 互斥键 |
| `owner_op_id` | TEXT | NOT NULL | 当前生效写入操作 |
| `gate_state` | INTEGER | NOT NULL | 1=Running,2=Done,3=Failed |
| `result_code` | TEXT | NULL | 完成状态 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

## 5. 写入状态机

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> GateOwned : acquire_chunk_write_gate
    GateOwned --> TmpWriting : open_writer(.tmp)
    TmpWriting --> Verifying : close + hash
    Verifying --> Finalized : rename .tmp -> .final
    Finalized --> GateDone : set gate result ok
    TmpWriting --> Failed : io error
    Verifying --> Failed : hash mismatch
    Failed --> GateDone : set gate result failed
```

## 6. 流程图（并发写折叠）

```mermaid
flowchart TD
    A[并发写请求 chunkX] --> B{是否抢到gate?}
    B -- 是 --> C[执行真实写入流程]
    C --> D[写tmp 校验 rename final]
    D --> E[发布gate结果]
    B -- 否 --> F[等待gate结果]
    F --> G[复用首写结果并返回]
```

## 7. 一致性与恢复

- 进程重启后扫描`.tmp`与`chunk_write_gate`：
  - gate=Running且tmp存在：根据`op_journal`决定继续校验提交或回滚删除tmp。
  - final存在但gate未Done：补写成功结果，保证等待者可收敛。
- rename必须是同文件系统原子操作；跨盘禁止直接rename，改为copy+fsync+atomic swap。
- Reader默认零拷贝流式读取，依赖OS缓存，避免大块聚合后再发送。

## 8. 网络与传输策略

- 对大文件分块读取即发即传，不做大批量内存聚合。
- `append`场景按小批次分散发送，接收端按`chunk offset`重组。
- 支持背压：写端根据socket可写事件推进，避免瞬时拥塞。

## 9. 测试建议

- 故障注入：`rename_failed`,`disk_full`,`partial_write`。
- 多节点同`ChunkId pull`并发测试：应只产生一个final实体。
- layout回退测试：current miss时依次回退两版仍可读。
