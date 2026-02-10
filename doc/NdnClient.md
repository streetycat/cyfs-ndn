# NdnClient 设计文档

## 1. 模块定位

`NdnClient`是`NamedDataMgr`远程访问封装，基于HTTP在跨节点场景提供统一客户端能力。

## 2. 设计目标

- 将本地`NamedDataMgr`接口映射为远程调用语义。
- 提供重试、超时、鉴权签名、校验。
- 支持流式下载Chunk/对象，避免大内存聚合。

## 3. 接口映射

| 本地语义 | 远程API | 说明 |
|---|---|---|
| `get_object(obj_id)` | `GET /ndn/object/get` | 返回NamedObject |
| `open_reader_by_id` | `GET /ndn/object/stream` | 流式读取 |
| `pull_chunk` | `POST /ndn/chunk/pull` | 拉取并落本地 |
| `download_chunk` | `GET /ndn/chunk/get` | 仅下载到文件 |
| `pull_file_to_local` | 组合调用 | 下载并登记link/对象 |

## 4. 传输策略

- HTTP/1.1 chunked或HTTP/2流式传输。
- 对超大对象采用分段并行拉取，再在接收端组合。
- 默认启用完整性校验：Chunk按`sha256`，对象按`ObjId`。

## 5. 失败恢复

- 请求均携带`request_id`实现幂等重试。
- 网络中断后按Chunk粒度续传。
- 对同`ChunkId`多源下载启用“先到先得”，成功后取消其余下载。

## 6. 流程图（pull_file_to_local）

```mermaid
flowchart TD
    A[解析远端fileobject] --> B[拆分chunk列表]
    B --> C[并发检查本地已有chunk]
    C --> D[缺失chunk并发拉取]
    D --> E[逐块校验并写本地]
    E --> F[全部完成后校验file ObjId]
    F --> G[登记named_store/link]
```
