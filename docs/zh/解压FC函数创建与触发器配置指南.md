# 解压 FC 函数创建与触发器配置指南

解压功能由函数计算 FC 的事件函数承担：OSS 收到 `data/` 前缀的 zip 文件后触发函数，函数把文件解压并写回 OSS。本文记录控制台创建函数和配置触发器的操作步骤，供新环境搭建或重建时对照使用。

## 一、创建事件函数

1. 进入 **函数计算 FC → 函数列表**，点 **创建函数**，函数类型选 **事件函数**，再点 **创建事件函数**。

   ![创建函数：选择事件函数](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261201221937705.png)

2. **基础配置**：地域选中国香港，填函数名称（dev 为 `dev-unzip-oss`）；**弹性配置**按需求选择，内存建议不低于 1–2GB（16×32MiB 分片缓冲约 512MiB，加上 SDK 开销）；**函数代码**运行时选 python，首次创建用示例代码即可（后续也可以通过zip上传代码包）。

   ![基础配置与弹性配置](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261201221927547.png)

3. **请求处理程序**填 `index.handler`，执行超时时间填 1800 秒（示例；220GB 上限场景按实际带宽上调，建议 3600–7200 秒）；展开 **高级配置 → 权限**，函数角色选 `unzip`（已含 OSS 读写权限的自定义角色）。

   ![请求处理程序与函数角色](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261201221951189.png)

4. **高级配置 → 网络**：打开 **允许访问 VPC**，专有网络和交换机选默认生成的 VPC / 交换机；保持 **允许默认网卡访问公网** 开启，保证函数能访问 OSS 公网地址。

   ![网络：允许访问 VPC](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261201222039860.png)

5. **高级配置 → 存储 → 挂载 NAS 文件系统**：打开开关，选 NAS 文件系统与挂载点，填写远端目录和函数本地目录（用户 / 用户组填 0）。

   ![挂载 NAS 文件系统](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261201222004283.png)

   NAS 挂载盘上的文件可通过 <http://nas.neonexus.top/> 在浏览器中查看和管理，该二级域名指向一个用于管理 NAS 文件系统的 FC 应用。

6. **存储 → 挂载 OSS 对象存储**：保持关闭。函数通过 OSS SDK 直连，代码明确不经过 ossfs 挂载盘（大文件经 FUSE write-back 写入可能损坏），不需要挂载整个桶。

7. 点左下角 **创建**，函数创建完成。

## 二、配置 OSS 触发器

1. 进入函数详情页，切到 **触发器** 页签，点 **创建触发器**。

   ![函数详情 → 触发器页签](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261201222108775.png)

2. 按下图填写，点确定：
   - 触发类型：**对象存储 OSS（异步调用）**
   - Bucket：`test-dev-oss`
   - 文件前缀：`data/`；文件后缀：`zip`
   - 触发事件：`oss:ObjectCreated:PutObject`、`oss:ObjectCreated:PostObject`、`oss:ObjectCreated:CompleteMultipartUpload`（覆盖普通上传、表单上传、分片上传三种方式）
   - 角色：`AliyunOSSEventNotificationRole`

   ![创建触发器：OSS 事件与过滤规则](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261201222053267.png)

3. 回到触发器列表，确认新触发器状态为 **已启用**。之后上传到 `data/` 目录的 zip 文件会自动触发解压。