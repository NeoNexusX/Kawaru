# ACR 容器镜像服务使用指南

Kawaru 的容器镜像存放在阿里云容器镜像服务 ACR 的**个人版**实例里（dev / prod 共用），包括计算镜像 `kawaru/sxo`、应用镜像 `kawaru/kawaru` 和数据库镜像 `kawaru/kawaru-refdb`。本文记录在控制台创建镜像仓库、拿到仓库地址，再用 docker 推送 / 拉取镜像的步骤，供新环境开通或新增镜像仓库时对照使用。

## 一、进入容器镜像服务控制台

在阿里云控制台顶部搜索 **ACR**，在搜索结果里点 **控制台 → 容器镜像服务**。

![控制台搜索 ACR，进入「容器镜像服务」](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261202135224743.png)

## 二、进入个人版实例

左侧点 **实例列表**，在 **个人版实例** 卡片上点实例名进入。个人版免费，有配额限制。

![实例列表中的个人版实例](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261202135214183.png)

## 三、概览页：记下仓库地址

进入实例后默认停在 **概览** 页，右侧有两个仓库地址，后面 docker 命令全靠它们：

- **公网地址** `crpi-y6a776c9l4k3agmh.cn-hongkong.personal.cr.aliyuncs.com`：本机或公网机器推送 / 拉取用。
- **专有网络地址** `crpi-y6a776c9l4k3agmh-vpc.cn-hongkong.personal.cr.aliyuncs.com`：同地域 VPC 内的机器（ECS、轻量应用服务器、E-HPC INSTANT）用，不走公网流量。

![个人版实例概览页，右侧为公网与专有网络两个仓库地址](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261202135358439.png)

## 四、创建镜像仓库

1. 左侧 **仓库管理 → 镜像仓库**，点 **创建镜像仓库**。

   ![镜像仓库列表页，左上角为「创建镜像仓库」按钮](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261202135506882.png)

2. **仓库信息**：地域选 **中国香港**，命名空间选 **kawaru**（没有就先到 **命名空间** 页建一个），填仓库名称（示例为 `test`，仅演示），仓库类型选 **私有**，摘要写一句用途方便识别，点 **下一步**。

   ![创建镜像仓库第一步：填写仓库信息](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261202135203119.png)

3. **代码源**：选 **本地仓库**——镜像用 docker 命令行手动推送，不绑定 Git 仓库做自动构建。点 **创建镜像仓库**。

   ![创建镜像仓库第二步：代码源选「本地仓库」](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261202135439568.png)

## 五、推送和拉取镜像

创建完成后会进入仓库详情页，**基本信息 → 操作指南** 页签已经列好了全部命令。操作指南默认使用公网地址；需要走 VPC 内网时，把**登录、打标签、推送、拉取**四处域名统一换成 `-vpc` 域名——docker 按域名认证，登录与拉取必须使用同一个域名：

> 下文用 `kawaru/test:v1` 作为演示；实际项目仓库为 `kawaru/sxo`、`kawaru/kawaru`、`kawaru/kawaru-refdb`，标签是 `dev-latest` / `latest` / `dev-<sha>` / `sha-<sha>`（生产配置建议固定 digest）。

```bash
# 走 VPC 内网时，把下面所有命令中的域名统一换成 crpi-y6a776c9l4k3agmh-vpc.cn-hongkong.personal.cr.aliyuncs.com；登录也必须用 -vpc 域名

# 1. 登录：用户名填阿里云账号全名（不是 AccessKey ID）；密码是「访问凭证」页设置的固定密码（不是控制台登录密码）
docker login --username=<阿里云账号全名> crpi-y6a776c9l4k3agmh.cn-hongkong.personal.cr.aliyuncs.com

# 2. 给本地镜像打标签：<仓库地址>/<命名空间>/<仓库>:<版本>
docker tag <ImageId> crpi-y6a776c9l4k3agmh.cn-hongkong.personal.cr.aliyuncs.com/kawaru/test:v1

# 3. 推送
docker push crpi-y6a776c9l4k3agmh.cn-hongkong.personal.cr.aliyuncs.com/kawaru/test:v1

# 4. 拉取
docker pull crpi-y6a776c9l4k3agmh.cn-hongkong.personal.cr.aliyuncs.com/kawaru/test:v1
```

![仓库详情页「操作指南」页签：登录、拉取、推送命令与 VPC 地址说明](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261202135347481.png)

