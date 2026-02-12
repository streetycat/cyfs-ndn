# NdnClient 设计文档

## 1. 模块目标

`NdnClient` 是 `NamedDataMgr` 的远程 HTTP 封装客户端，提供跨节点读写访问。

1. 构造时绑定对端 `url`，接口语义尽量与 `NamedDataMgr` 对齐。
2. 覆盖 `NamedDataMgr` 全量接口的跨端能力。
3. 支持可选网络访问控制参数（超时、鉴权、限速、重试策略）。
4. 如果本机存在 `NamedDataMgr`，可选择将拉取结果落入本地；否则只做流式消费/下载。

---

## 2. 接口定义（Rust 风格）

```rust
pub struct NdnClientConfig {
    pub base_url: String,
    pub auth: Option<AuthConfig>,
    pub timeout_ms: u64,
    pub retry: RetryPolicy,
    pub net_ctrl: NetControl,
    pub local_mgr: Option<Arc<dyn NamedDataMgr>>,
}

pub trait NdnClientApi: Send + Sync {
    // 路径与对象访问
    async fn add_file(&self, path: &str, obj_id: ObjId, opts: NetOpts) -> Result<()>;
    async fn add_dir(&self, path: &str, obj_id: ObjId, opts: NetOpts) -> Result<()>;
    async fn stat(&self, path: &str, opts: NetOpts) -> Result<PathStat>;
    async fn stat_by_objid(&self, obj_id: ObjId, opts: NetOpts) -> Result<ObjStat>;
    async fn list(&self, path: &str, pos: u32, page_size: u32, opts: NetOpts) -> Result<ListResp>;

    async fn open_reader(&self, path: &str, opts: ReaderNetOpts) -> Result<RemoteReader>;
    async fn open_reader_by_id(&self, obj_id: ObjId, opts: ReaderNetOpts) -> Result<RemoteReader>;
    async fn get_object(&self, obj_id: ObjId, opts: NetOpts) -> Result<NamedObject>;

    // 拉取与写入
    async fn pull(&self, path: &str, ctx: PullContext, opts: NetOpts) -> Result<PullTicket>;
    async fn pull_by_objid(&self, obj_id: ObjId, ctx: PullContext, opts: NetOpts) -> Result<PullTicket>;

    async fn create_file(&self, path: &str, expect_size: Option<u64>, opts: NetOpts) -> Result<RemoteFileHandle>;
    async fn append(&self, file: &RemoteFileHandle, data: &[u8], opts: StreamOpts) -> Result<AppendResp>;
    async fn close_file(&self, file: RemoteFileHandle, opts: NetOpts) -> Result<CloseResp>;
    async fn cacl_name(&self, path: &str, opts: NetOpts) -> Result<CaclResp>;

    async fn erase_obj_by_id(&self, obj_id: ObjId, opts: NetOpts) -> Result<EraseResp>;

    // 本地落盘组合（若 local_mgr 存在）
    async fn pull_chunk_into_local(&self, chunk_id: ChunkId, opts: PullIntoLocalOpts) -> Result<PullIntoLocalResp>;
    async fn pull_file_into_local(&self, obj_id: ObjId, opts: PullIntoLocalOpts) -> Result<PullIntoLocalResp>;
}
```

---

## 3. 网络协议要点

1. 使用 HTTP 流式传输，遵循“能发即发”。
2. `append` 支持多次分片提交，最终 `close/cacl` 提交对象化。
3. 避免客户端内存聚合巨大块，发送端与接收端都采用分段流式。
4. 对大文件可并发拉取 chunk，再在接收端按顺序组装。

---

## 4. 关键流程

### 4.1 远程读取流程

```mermaid
flowchart TD
    A[open_reader(path/obj)] --> B[HTTP GET with auth]
    B --> C[NdnService 调 NamedDataMgr]
    C --> D[服务端流式返回]
    D --> E[客户端直接消费或落本地]
```

### 4.2 远程写入（逻辑上 pull-only）

```mermaid
flowchart TD
    A[NdnClient 发起写请求] --> B[服务端创建反向 pull 任务]
    B --> C[服务端反连客户端 NDN 拉取]
    C --> D[服务端写入 NamedDataMgr]
    D --> E[返回写入完成状态]
```

### 4.3 本地缓存可选分支

```mermaid
flowchart TD
    A[收到远程数据] --> B{local_mgr 是否存在?}
    B -- 否 --> C[仅返回流/保存本地文件]
    B -- 是 --> D[调用 local_mgr 存储]
    D --> E[返回缓存命中信息]
```

---

## 5. 错误模型

| 错误码 | 语义 |
|---|---|
| `REMOTE_PATH_BUSY` | 目标路径正被写会话占用 |
| `REMOTE_NEED_PULL` | 远端对象已绑定但未物化 |
| `AUTH_DENIED` | 路由层鉴权失败 |
| `NETWORK_RETRY_EXHAUSTED` | 网络重试用尽 |
| `LOCAL_CACHE_UNAVAILABLE` | 请求缓存但本地无 NamedDataMgr |

---

## 6. 一致性与幂等

1. 每个变更请求携带 `request_id`，服务端做幂等去重。
2. `append` 分片使用 `seq_no`，防重复写入。
3. 写流程完成前客户端可断线重连并继续查询 `ticket` 状态。

---

## 7. 测试设计

1. 模拟网络抖动与中断，验证断点（chunk 级）续传。
2. 验证“无 local_mgr 时不可缓存”的约束。
3. 验证流式发送不出现超大内存峰值（压力测试）。

---

## 8. 兼容性

1. 所有请求体增加 `api_ver` 字段，支持版本协商。
2. 未识别可选参数按默认行为处理。
3. 与 `NamedDataMgr` 新接口同步扩展，保持命名与语义一致。
