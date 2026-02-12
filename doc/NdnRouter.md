# NdnRouter 设计文档

## 1. 模块目标

`NdnRouter` 嵌入 `cyfs-gateway`，负责把 HTTP 请求路由到正确的 `NdnService`，并执行权限鉴定。

1. URL/方法解析与路由分发。
2. 鉴权、配额、可选计费校验。
3. 请求上下文注入（trace_id、caller、权限域）。
4. 与 gateway 生态保持兼容。

---

## 2. 路由模型

### 2.1 路由键

| 维度 | 说明 |
|---|---|
| `pool_id` | 资源池 |
| `ndm_id` | NamedDataMgr 实例 |
| `resource_type` | path/object/chunk/control |
| `op` | get/list/stat/pull/write... |

### 2.2 `route_table`（逻辑配置）

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `route_id` | TEXT | PK | 规则 ID |
| `pool_id` | TEXT | NOT NULL | pool |
| `ndm_id` | TEXT | NOT NULL | ndm |
| `match_expr` | TEXT | NOT NULL | URL/方法匹配表达式 |
| `service_id` | TEXT | NOT NULL | 目标 NdnService |
| `auth_policy_id` | TEXT | NOT NULL | 鉴权策略 |
| `priority` | INTEGER | NOT NULL | 路由优先级 |
| `enabled` | INTEGER | NOT NULL DEFAULT 1 | 是否生效 |

约束：`UNIQUE(pool_id, ndm_id, match_expr, priority)`。

### 2.3 `auth_policy`

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `auth_policy_id` | TEXT | PK | 策略 ID |
| `mode` | INTEGER | NOT NULL CHECK IN (1,2,3) | 1=allowlist,2=token,3=paid |
| `rules_blob` | BLOB | NOT NULL | 规则定义 |
| `quota_blob` | BLOB | NULL | 配额策略 |
| `updated_at` | INTEGER | NOT NULL | 更新时间 |

---

## 3. Rust 接口（路由层）

```rust
pub trait NdnRouterApi: Send + Sync {
    async fn route(&self, req: HttpRequest) -> Result<HttpResponse>;

    // 管理接口
    async fn add_route_rule(&self, req: AddRouteRuleReq) -> Result<()>;
    async fn update_route_rule(&self, req: UpdateRouteRuleReq) -> Result<()>;
    async fn remove_route_rule(&self, route_id: &str) -> Result<()>;

    async fn set_auth_policy(&self, req: SetAuthPolicyReq) -> Result<()>;
    async fn check_permission(&self, req: CheckPermissionReq) -> Result<PermissionResult>;
}
```

高频复合建议：`route_with_auth(req)`，把“匹配 + 鉴权 + 转发”合并减少重复查表。

---

## 4. 请求处理流程

```mermaid
flowchart TD
    A[HTTP Request] --> B[解析 URL/Method/Header]
    B --> C[匹配 route_table]
    C --> D{匹配成功?}
    D -- 否 --> E[404/405]
    D -- 是 --> F[执行 auth_policy]
    F --> G{通过?}
    G -- 否 --> H[403/402]
    G -- 是 --> I[转发到目标 NdnService]
    I --> J[返回响应 + 审计日志]
```

---

## 5. 权限与安全

1. 最小权限原则：按 `pool/ndm/path 前缀/op` 授权。
2. 支持临时 token 与过期校验。
3. 对高成本接口（pull/write）可加配额与速率限制。
4. 审计日志包含：`caller`, `op`, `target`, `result`, `latency`。

---

## 6. 一致性与容错

1. 路由配置采用版本号热更新，原子替换读快照。
2. 转发失败可按幂等规则重试（仅 GET/显式幂等写）。
3. 权限系统不可用时默认拒绝高风险写请求（fail-closed）。

---

## 7. 与 cyfs-gateway 集成

1. 作为插件模块挂载，复用 gateway 的中间件链。
2. 与现有 tracing/metrics 统一。
3. 细节实现以 `https://github.com/buckyos/cyfs-gateway.git` 为准，本文定义 NDN 侧约束。

---

## 8. 测试设计

1. 路由匹配优先级与冲突测试。
2. 鉴权规则覆盖测试（allow/deny/paid/quota）。
3. 配置热更新无中断测试。
4. 转发失败与重试语义测试。
