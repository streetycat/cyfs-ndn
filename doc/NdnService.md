# NdnService 设计文档

## 1. 模块定位

`NdnService`提供节点侧NDN服务入口，处理客户端对`Chunk/NamedObject`的读写请求：

- 读请求：调用`NamedDataMgr`读取本地数据。
- 写请求：先写入`file_buffer`，完成后由`NamedDataMgr`提交。
- 提供鉴权、限流、审计、错误映射。

## 2. 接口面

| 接口 | 方法 | 说明 |
|---|---|---|
| `/ndn/object/get` | GET | 按ObjId读取对象或inner-path |
| `/ndn/chunk/get` | GET | 按ChunkId流式读取 |
| `/ndn/file/create` | POST | 创建写会话 |
| `/ndn/file/append` | POST | 分段追加写 |
| `/ndn/file/close` | POST | 关闭写会话 |
| `/ndn/file/commit` | POST | 提交为对象并绑定path |
| `/ndn/pull` | POST | 触发远端拉取 |

## 3. 请求处理流程

```mermaid
flowchart TD
    A[HTTP请求] --> B[鉴权/权限检查]
    B --> C{读 or 写}
    C -- 读 --> D[NamedDataMgr.open_reader/open_reader_by_id]
    D --> E[流式返回]
    C -- 写 --> F[file_buffer open/append/close]
    F --> G[NamedDataMgr.commit_file]
    G --> H[返回obj_id]
```

## 4. 一致性要求

- 写链路必须携带`session_id + fence_token`，防止旧会话覆盖。
- `append`幂等键：`buffer_id + seq_no`，重复包不重复落盘。
- `commit`采用`op_id`幂等，支持超时重试。

## 5. 状态与错误码

- 状态：`OPEN`,`APPENDING`,`CLOSED`,`COMMITTING`,`DONE`,`FAILED`。
- 关键错误码：`PATH_BUSY`,`LEASE_CONFLICT`,`NEED_PULL`,`OBJ_VERIFY_FAILED`,`EPOCH_CONFLICT`。

## 6. 性能策略

- 读写均采用流式IO，尽量利用OS page cache。
- 网络可写即发送，不做大包等待聚合。
- 大文件默认分块并发窗口可配置（如`max_inflight_chunks`）。
