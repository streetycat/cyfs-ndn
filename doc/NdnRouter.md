# NdnRouter 设计文档

## 1. 模块定位

`NdnRouter`嵌入`cyfs-gateway`，负责解析NDN相关HTTP请求并路由到正确`NamedDataMgr`服务。

## 2. 主要职责

- URL解析：识别`pool_id/ndm_id/path/obj_id/chunk_id`。
- 路由分发：将请求投递到目标`NamedDataMgr`实例。
- 权限鉴定：身份认证、ACL、配额与可选计费校验。
- inner-path处理：支持对象层多级inner-path解析。

## 3. 路由模型

| 维度 | 键 | 说明 |
|---|---|---|
| 租户隔离 | `pool_id` | zone/集群隔离 |
| 实例隔离 | `ndm_id` | NamedDataMgr命名空间 |
| 访问目标 | `path/obj/chunk` | 选择path接口或object接口 |

## 4. 请求处理流程

```mermaid
flowchart TD
    A[入口HTTP请求] --> B[解析cyfs扩展头与URL]
    B --> C[鉴权与权限校验]
    C --> D[定位pool_id/ndm_id]
    D --> E{R-Link or O-Link}
    E -- R-Link --> F[按path转发NamedDataMgr]
    E -- O-Link --> G[按obj/chunk转发NamedDataMgr]
    F --> H[返回响应]
    G --> H
```

## 5. 安全策略

- 读写权限分离：`ndn.read`,`ndn.write`,`ndn.admin`。
- 对写接口强制会话签名和重放保护（nonce + timestamp）。
- 大流量下载支持限速与连接配额，防止网关资源挤兑。

## 6. 错误语义映射

- 后端`PATH_BUSY/LEASE_CONFLICT` -> HTTP `409`。
- 后端`NEED_PULL` -> HTTP `425`（Too Early语义扩展）或`409`（兼容模式）。
- 权限错误 -> HTTP `401/403`。

## 7. 与 cyfs-gateway 协同

- 复用gateway的认证与观测能力。
- 路由层不持久化业务状态，仅做转发与策略控制。
- 具体实现细节与插件挂载点按`cyfs-gateway`仓库实际代码对齐。
