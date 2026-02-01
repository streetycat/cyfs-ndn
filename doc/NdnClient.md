# NdnClient 设计文档

## 1. 定位与边界

NdnClient 通过 HTTP 协议对 NamedDataMgr 进行远程封装，实现跨节点访问与数据拉取。其目标是轻量客户端能力，不直接管理 path 元数据。

## 2. 核心目标

1. cyfs:// over HTTP 访问对象与 chunk。
2. 支持 pull 与 download 语义区分。
3. 支持 qcid 校验与可选强校验。

## 3. 关键接口

1. `get_obj_by_url(url) -> NamedObject`
   - 获取对象元数据。

2. `get_chunk_reader_by_url(url) -> Reader`
   - 获取 chunk reader，支持 inner-path 解析。

3. `pull_chunk(url, ndm_ctx)`
   - 拉取 chunk 并写入 NamedDataMgr。

4. `download_chunk(url, local_path)`
   - 仅下载到本地文件，不影响 NamedDataMgr。

5. `pull_file_to_local(url, local_path)`
   - 下载文件到本地并登记 link。

6. `pull_dir_to_local(url, local_path)`
   - 下载目录，并在 NamedDataMgr 中登记对象与 link。

## 4. 一致性与校验

1. 默认进行 sha256 校验。
2. 对 ExternalLink 的 qcid 检查仅在访问前进行。

## 5. 流程与状态图

### 5.1 pull_chunk 流程

```mermaid
flowchart TD
  A[解析 URL] --> B[请求 chunk]
  B --> C[下载数据]
  C --> D[sha256 校验]
  D --> E[写入 store_layout]
  E --> F[更新 named_store]
```

## 6. 测试友好设计

1. 支持注入网络中断与重试场景。
2. 支持模拟 qcid 不匹配。
