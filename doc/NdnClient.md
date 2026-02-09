# NdnClient 模块设计

## 1. 模块定位

`NdnClient` 是 `NamedDataMgr` 的 HTTP 远程封装，提供跨节点访问能力。

- 通过 cyfs 扩展 HTTP 请求对象/chunk/path 资源。
- 提供 `pull`（落入本地 NamedDataMgr）与 `download`（只落本地文件）两类语义。
- 支持流式传输，避免大块聚合缓存。

## 2. 接口设计

```rust
#[async_trait]
pub trait NdnClient {
    async fn get_object_by_url(&self, url: &str) -> Result<NamedObject>;
    async fn open_chunk_reader_by_url(&self, req: OpenChunkByUrlReq) -> Result<ReaderHandle>;

    async fn pull_chunk(&self, req: PullChunkReq) -> Result<PullResult>; // 写入本地 NamedDataMgr
    async fn download_chunk(&self, req: DownloadChunkReq) -> Result<()>; // 仅下载文件

    async fn pull_file_to_local(&self, req: PullFileToLocalReq) -> Result<PullResult>;
    async fn pull_dir_to_local(&self, req: PullDirToLocalReq) -> Result<PullResult>;
}
```

## 3. 协议约定

- 请求头包含：`x-cyfs-op-id`、`x-cyfs-pool`、`x-cyfs-ndm`、`x-cyfs-auth`。
- 流式响应：收到数据立即写入下游（socket -> writer），不做全量缓存。
- 对多块大对象采用分段并发拉取，接收端按序组装。

## 4. 幂等与重试

- 同一 `x-cyfs-op-id` 的重复 `pull_chunk` 必须幂等。
- 网络错误使用指数退避重试，可配置最大次数。
- 对 `409 RESOURCE_BUSY` 采用等待后重试，不直接失败。

## 5. 核心流程

```mermaid
flowchart TD
    A[构造HTTP请求] --> B[发送到 NdnRouter]
    B --> C{响应类型}
    C -->|2xx + stream| D[边收边写 NamedDataMgr/file]
    C -->|409| E[退避重试]
    C -->|4xx/5xx| F[返回错误]
    D --> G[校验 ObjId/ChunkId]
    G --> H[完成]
```

## 6. 安全与校验

- HTTP 默认启用签名验证（可按环境配置）。
- HTTPS 可关闭二次签名验证，但建议跨域场景开启。
- 拉取完成后必须做内容哈希校验，防止中间链路篡改。

## 7. 测试点

- 弱网重传、超时、断流恢复。
- 远端返回 chunklist/单 chunk/inline 三种形态兼容。
- 与本地 `file_buffer` 的断点恢复联动测试。
