# 文件上传业务与 OSS 生命周期

本文档面向新接手的开发者，介绍文件上传业务的整体流程。当前系统只支持将 imzML 数据打包成 ZIP 后上传。回调事务、失败回收等实现细节见 [异步任务与回调架构](异步任务与回调架构.md)。

## 1. 业务目标

上传的文件内容不经过后端服务器，由前端直接上传到 OSS。后端只负责：

- 上传前检查文件信息、重复文件和用户配额。
- 创建文件记录并签发 OSS 临时上传凭证。
- 接收函数计算（FC）的解包结果，维护文件状态。
- 清理失败和过期的上传记录及遗留对象。

这样可以避免大文件占用 API 服务的网络带宽和内存。

## 2. 整体架构

```mermaid
flowchart LR
    User[用户] --> Frontend[前端]
    Frontend --> API[FastAPI 后端]
    API --> DB[(数据库)]
    API -- 投递任务 --> Broker[(Redis Broker)]
    Broker -- 消费任务 --> Worker[Celery Worker]
    Worker --> OSS[(OSS)]
    Frontend -- 使用 STS 直传 --> OSS
    OSS -- 上传事件 --> FC[解包 FC]
    FC -- 上传结果回调 --> API
    FC --> OSS
```

| 模块 | 职责 |
|---|---|
| 前端 | 计算文件哈希、调用预检、获取 STS、直传 OSS |
| FastAPI | 用户鉴权、文件记录、配额、状态和回调处理 |
| OSS | 保存上传 ZIP、解包后的 imzML/ibd 以及预览文件 |
| 解包 FC | 解压 ZIP、检查文件内容并回调后端 |
| Celery | 执行 OSS 操作和定时清理任务 |
| 数据库 | 保存文件、用户关联和解包结果 |

## 3. 核心 API

| API | 调用方 | 作用 |
|---|---|---|
| `POST /files/preflight` | 前端 | 上传预检，创建文件记录或完成秒传 |
| `POST /files/upload` | 前端 | 获取 OSS 上传路径和 STS 临时凭证 |
| `POST /callback/oss_upload_callback` | 解包 FC | 报告解包成功或失败 |
| `GET /files/{public_id}/metadata` | 前端 | 查询文件当前状态和基本信息 |

前端接口使用 Bearer Token 鉴权，FC 回调使用专用 Token 鉴权。

文件对外统一用 `public_id`（16 位 base62 随机串）标识，接口不返回内部自增 `file_id`；路径中的 `public_id` 格式不合法时直接返回 422。元数据接口为可选登录：公开文件任何人可查；私有文件只有持有者或管理员可查，其他人一律 404，因此前端轮询自己私有文件的状态时必须携带 `Authorization` 头。

### 3.1 仪器元数据

上传预检、文件列表、详情和 `PATCH /files/{public_id}` 使用下列三个独立字段。文件存字符串，集合按同名 JSON 数组保存多个值。

| 字段 | 示例 | 约定 |
|---|---|---|
| `instrument_model` | `timsTOF fleX` | 型号可选。未知或清空时传空串，集合传空数组 |
| `analyzer` | `Q-TOF` | 质量分析器类型，保留历史 `FTICR` 和 `FTMS` 拼写 |
| `ionisation_source` | `MALDI` | 实际电离源，允许与型号建议值不同 |

前端负责分组和预填。后端保存提交值，PATCH 省略的字段保持原值。旧客户端仅在 `analyzer` 提交已知完整型号时，后端拆出型号和类型，保留原电离源。文件和集合都能单独按型号或分析器筛选。旧筛选条件中的型号仍按型号查询，同一字段的多个值按 OR 匹配。分类统计沿用 `GET /stats/files/classification`，`field` 可分别传上述字段。

部署前备份数据库，按[数据库迁移指南](数据库迁移指南.md)先执行迁移再启动新版服务。迁移 `e24a9b6d81cf` 为 `fileindb` 和 `datacollection` 增加型号列，只拆分已知完整型号，保留其余自填文本。新处理任务传递三个字段，旧 Zarr 由前端兼容读取。旧版文件表只能保存一个值，降级无法无损保留型号和手改的分析器，需要完整回滚时请恢复备份。

## 4. 上传流程

```mermaid
sequenceDiagram
    autonumber
    actor User as 用户
    participant FE as 前端
    participant API as 后端
    participant DB as 数据库
    participant OSS as OSS
    participant FC as 解包 FC

    User->>FE: 选择 ZIP 文件
    FE->>FE: 计算业务哈希和原始文件大小
    FE->>API: 调用上传预检
    API->>DB: 检查重复文件和配额，创建文件记录
    API-->>FE: 返回 public_id 和是否秒传

    alt 可以秒传
        FE-->>User: 上传完成
    else 需要上传
        FE->>API: 使用 public_id 获取 STS
        API-->>FE: 返回 OSS 路径和临时凭证
        FE->>OSS: 直传 ZIP
        OSS->>FC: 触发解包任务
        FC->>OSS: 写入 imzML 和 ibd
        FC->>API: 回调解包结果
        API->>DB: 保存路径并更新文件状态
        API-->>FC: 回调处理完成
        FE->>API: 查询文件状态（携带登录态）
        API-->>FE: completed 或 failed
    end
```

结合上图，几条关键规则：

- 预检通过即创建文件记录并占用用户配额；上传失败或过期后由清理任务退还。
- 如果其他用户已成功上传过相同文件，预检直接返回秒传（`is_reuse=true`），前端不应再调用上传接口。
- 需要上传时，前端以预检返回的 `public_id` 作为表单字段 `pre_public_id`，换取 OSS 目标路径和 STS 临时凭证。凭证只对这一个对象有效，上传路径由后端指定，前端不能自行拼接。
- 返回的 `oss_path` 形如 `data/{file_verify_code}/{file_id}.zip`，对象键中仍含内部 `file_id`（解包 FC 从文件名解析后回调后端），这是当前有意保留的暴露点，见 [文件存储与生命周期架构](文件存储与生命周期架构.md) 3.4 节。
- ZIP 直传成功后，OSS 事件触发解包 FC，将 imzML 和 ibd 写回 OSS 并回调后端。
- 后端校验通过后，文件状态才变为 `completed`；校验或解包失败则为 `failed`。

## 5. 文件状态

```mermaid
stateDiagram-v2
    [*] --> Preflight: 预检创建记录并预占配额
    Preflight --> Uploading: 成功签发 STS
    Uploading --> Uploading: 获取 STS / 直传 / 等待回调
    Uploading --> Completed: 回调校验及持久化成功
    Uploading --> Failed: 解包或校验失败
    Completed --> Failed: 后续标签或预览任务投递失败
    Preflight --> Removed: 空路径且超过预检 TTL
    Uploading --> Removed: 空路径且超过预检 TTL
    Failed --> Removed: 失败记录过期清理
    Removed --> [*]
```

| 状态 | 含义 |
|---|---|
| 预检态（内部值为空字符串） | 已创建记录并预占配额，尚未成功签发 STS |
| `uploading` | 已成功签发 STS，正在上传或等待回调 |
| `completed` | 解包和校验完成，可以用于后续业务 |
| `failed` | 上传、解包或回调校验失败 |

OSS 直传成功不等于业务上传成功，客户端应以数据库状态 `completed` 为准。

## 6. 对象保留与清理

上传成功后，OSS 中保留三类核心对象：源 ZIP、解包出的 imzML 和 ibd，以及后续生成的预览图。imzML 和 ibd 是正式业务文件，长期保留；下载只读取 imzML 和 ibd，源 ZIP 超过保留期后由定时任务 `cleanup_source_zips` 删除。

清理由应用定时任务和 OSS 生命周期规则共同完成：

- 长时间未上传、未收到回调或已过期的记录，由定时任务清理数据库记录并退还用户配额。
- 已知路径的失败对象由清理任务显式删除。
- 后端不知道完整路径的遗留对象，依赖 OSS 生命周期规则回收；成功上传的对象会被标记为持久保留，不受生命周期规则影响。

## 延伸阅读

回调事务边界、失败回收方式和幂等问题见 [异步任务与回调架构](异步任务与回调架构.md)。
