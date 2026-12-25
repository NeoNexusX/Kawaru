# RAM 用户和角色创建指南

本文记录阿里云帐号中测试服RAM用户和角色创建过程，供后续接手人在新环境创建、或排查权限问题时对照使用。

dev 与 prod 的 RAM 身份完全分开，不共用用户、角色或密钥：

| 环境 | RAM 用户（长期 AK） | RAM 角色（STS） |
|---|---|---|
| dev | `kawaru-dev-backend` | `test-dev-oss` |
| prod | `kawaru-prod-backend` | `kawaru-oss-sts-access` |

命名不必照抄，能区分环境和用途即可。

## 背景：AK 与角色的分工

后端只有一把长期 AK（RAM 用户所有），角色只用于签发 STS 临时凭证：

- **AK 只在服务器进程内使用**：直连 OSS（增删查、打标签、预签名下载 URL、中转下载）、调用 STS AssumeRole、提交 EHPC 作业。
- **凡是凭证要交给服务器之外的**（前端浏览器直传/直读、EHPC 作业容器读写 OSS），一律经 `OSS_ROLE_ARN` 角色 AssumeRole 签发临时凭证，并按 run 收窄会话策略。


## 一、创建 RAM 角色（dev 为 `test-dev-oss`）

1. 控制台进入 **RAM 访问控制 → 身份管理 → 角色**，点右上角 **创建角色**。

   ![RAM 控制台角色列表页，右上角为「创建角色」入口](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261201222155623.png)

2. 信任主体类型选 **云账号**，信任主体名称选 **当前云账号**，填写角色名，点确定。

   ![创建角色面板：可信实体类型选「云账号」，填写角色名](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261201222120276.png)

   - 确定时会弹 **安全验证**（手机验证码或扫脸），验证通过才会创建。
   - 默认信任整个云账号；如需更严，创建后在角色详情 **信任策略** 页签把信任对象收窄到指定 RAM 用户（如 `kawaru-dev-backend`）。
3. 创建成功进入角色详情页，复制 **ARN**（形如 `acs:ram::<账号ID>:role/test-dev-oss`），填到服务器 `.env` 的 `OSS_ROLE_ARN`。
4. 新角色的权限列表是空的，详情页还有两件事必须做：
   - **权限管理 → 新增授权**：挂覆盖目标桶的自定义策略（GetObject / PutObject / DeleteObject / ListObjects / 打标签等，资源限定 `acs:oss:*:*:<桶名>/*`）。

     ![角色详情 → 权限管理 → 新增授权，挂桶策略](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261201222144067.png)


## 二、创建 RAM 用户（dev 为 `kawaru-dev-backend`）

1. 控制台进入 **RAM 访问控制 → 身份管理 → 用户**，点 **创建用户**。
2. 填登录名称，访问配置**只勾** **使用永久 AccessKey 访问**（不开控制台访问），勾选「我确认必须创建 AccessKey」，点确定。

   ![创建用户面板：访问配置只勾「使用永久 AccessKey 访问」](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261201222209724.png)

3. 创建成功后页面会显示 **AccessKey ID / AccessKey Secret**。**Secret 只显示这一次**。
4. 在用户列表该行点 **新增授权**，挂两类权限：
   - 目标桶的 OSS 操作权限（Get / Put / Delete / List / Tag，资源限定目标桶，不要给 `oss:*`）；
   - EHPC 提交权限（`ehpc:CreateJob`），作业提交用它做控制面认证。

   ![用户列表行内「新增授权」，挂 OSS 与 EHPC 策略](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261201222222952.png)

## 三、与服务器配置的对应关系

| `.env` / 配置项 | 来源 |
|---|---|
| `OSS_ACCESS_KEY_ID` / `OSS_ACCESS_KEY_SECRET` | RAM 用户的 AccessKey |
| `OSS_ROLE_ARN` | RAM 角色的 ARN |

## 四、给用户授予服务权限

RAM 用户创建后默认没有任何权限，必须授予对应策略才能使用相应服务。dev 用户 `kawaru-dev-backend` 在 **用户详情 → 权限管理 → 个人权限** 下挂了三个系统策略：

| 系统策略 | 用途 |
|---|---|
| `AliyunOSSFullAccess` | 管理对象存储服务（OSS）权限——上传、下载、删除、打标签 |
| `AliyunSTSAssumeRoleAccess` | 调用 STS 服务 AssumeRole 接口的权限——签发前端直传/直读的临时凭证 |
| `AliyunEHPCFullAccess` | 管理弹性高性能计算（EHPC）的权限——提交计算作业 |

![用户详情 → 权限管理，授予 OSS / STS / EHPC 三个系统策略](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261201222237185.png)

