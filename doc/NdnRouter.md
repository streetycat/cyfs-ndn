# NdnRouter 模块设计

## 1. 模块定位

`NdnRouter` 嵌入 `cyfs-gateway`，负责解析 HTTP 请求并路由到正确的 `NamedDataMgr` 实例。

- 解析 `pool_id/ndm_id/path/obj_id/chunk_id`。
- 执行权限鉴定（身份、授权、配额/计费）。
- 将请求转译为 `NamedDataMgr` 调用并返回流式响应。
- 支持 O-Link（对象入口）与 R-Link（路径入口）两种访问。

> 具体网关细节参考 `https://github.com/buckyos/cyfs-gateway.git`。

## 2. 路由表设计（逻辑）

| 路由类型 | 示例 | 转发目标 | 说明 |
|---|---|---|---|
| `GET /o/{obj_id}` | 按对象读取 | `open_reader_by_id` | 支持 inner-path |
| `GET /r/{path}` | 按路径读取 | `open_reader` | 先 longest-prefix 解析 |
| `POST /pull` | 拉取对象/路径 | `pull_obj/pull_path` | 异步任务化 |
| `POST /chunk/push` | push_chunk | `begin/complete_chunk_write` | 服务端接收后落库 |
| `DELETE /o/{obj_id}` | 本地驱逐 | `erase_obj_local` | 不改 path 绑定 |

## 3. 权限模型

| 级别 | 规则 | 失败码 |
|---|---|---|
| 身份认证 | 校验签名/令牌 | 401 |
| 资源授权 | 校验路径/对象 ACL | 403 |
| 计费配额 | 校验额度、速率 | 402/429 |

说明：权限在路由层前置，避免无权限请求进入存储路径。

## 4. 关键流程

```mermaid
flowchart TD
    A[接收HTTP请求] --> B[解析资源标识]
    B --> C[认证 + 鉴权 + 配额]
    C --> D{O-Link or R-Link}
    D -->|O-Link| E[调用 NamedDataMgr.open_reader_by_id]
    D -->|R-Link| F[调用 NamedDataMgr.open_reader]
    E --> G[流式返回]
    F --> G
    C --> X[权限失败返回 401/403/429]
```

## 5. inner-path 处理

- R-Link：`/r/{path}` 进入 `NamedDataMgr.resolve_path`，由 fs-meta-db 做最长匹配。
- O-Link：对象 ID 直接解析对象内部字段路径。
- 解析失败统一返回 `404/422`（不存在/语义错误）。

## 6. 与一致性机制的协作

- 对修改类请求透传 `op_id`，由 NamedDataMgr 做幂等与冲突控制。
- 收到 `RESOURCE_BUSY` 时返回 `409`，客户端可重试。
- Router 本身无业务事务状态，保持无状态可水平扩展。

## 7. 测试要点

- 多租户（pool/ndm）路由正确性。
- 大文件流式回压（发送端快于接收端）。
- 权限边界：匿名访问、越权路径、计费不足。
