# NdnRouter 设计文档

## 1. 定位与边界

NdnRouter 嵌入 cyfs-gateway，负责解析 HTTP 请求并转发到正确的 NamedDataMgr，进行权限鉴定与协议适配。具体实现细节参考 cyfs-gateway 仓库。

## 2. 核心目标

1. 正确解析 cyfs:// URL 与 inner-path。
2. 完成权限与付费鉴定。
3. 处理 rhttp 与 push_chunk。

## 3. 关键接口

1. `route_request(http_req) -> ndm_req`
   - 解析 URL 并定位目标 NamedDataMgr。

2. `auth_check(identity, action) -> Result`
   - 权限认证与审计。

3. `handle_object_get(ndm_req) -> http_resp`
   - 对象读取与 inner-path 解析。

4. `handle_push_chunk(ndm_req) -> http_resp`
   - 上传 chunk（服务端接收）。

5. `handle_rhttp(ndm_req) -> http_resp`
   - 反向 HTTP 请求通道。

## 4. 流程与状态图

### 4.1 请求处理流程

```mermaid
flowchart TD
  A[HTTP 请求] --> B[解析 URL]
  B --> C[权限校验]
  C --> D[投递 NamedDataMgr]
  D --> E[返回结果]
```

## 5. 测试友好设计

1. 支持模拟鉴权失败与过期 token。
2. 支持模拟 inner-path 解析错误。
