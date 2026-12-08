# CDN 加速域名配置指南

Kawaru 的 RAW 文件下载和 zarr 读取走 CDN：测试服 `gdn.neonexus.top` 回源 `test-dev-oss`，正式服 `cdn.neonexus.top` 回源 `official-oss`，接口返回的就是 CDN 链接。本文记录在阿里云 CDN 控制台把一个 OSS 桶接到加速域名下的步骤，供新增环境或更换域名时对照使用。

## 一、进入域名管理

控制台进入 **CDN → 域名管理**，这里能看到已有的加速域名和各自的回源桶。点 **添加域名**。

![CDN 域名管理列表，左上角为「添加域名」按钮](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261202135428167.png)

## 二、添加域名：域名信息

1. 加速区域选 **全球**（含中国内地时域名必须已备案），填加速域名（示例为 `test.neonexus.top`，不支持泛域名），业务类型选 **大文件下载**，资源组保持默认。

   ![添加域名第一步：加速区域、加速域名与业务类型](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261202135333757.png)

2. 源站信息点 **新增源站信息**：类型选 **OSS域名**，下拉框里选要回源的桶（如 `official-oss.oss-cn-hongkong.aliyuncs.com`），优先级 / 权重 / 端口保持默认，点确定。

   ![新增源站信息：类型选「OSS 域名」并选择回源桶](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261202135451901.png)

3. 表单里能看到源站已列出，勾选底部的 **数据传输合规承诺**，点 **下一步**。

   ![源站添加完成，勾选合规承诺后点「下一步」](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261202135301676.png)

## 三、推荐配置

域名添加成功的提示页会推荐一组缓存配置（缓存过期时间、忽略参数等），**保持默认直接点下一步**即可，这些以后都能在域名的 **管理** 页面里改。

![推荐配置页：缓存过期时间与忽略参数保持默认](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261202135315758.png)

## 四、配置 CNAME

CDN 会给每个加速域名分配一个 CNAME（如 `test.neonexus.top.w.cdngslb.com`），要到 DNS 服务商把它解析过去，CDN 才会生效。

1. 回到 **域名管理**，新域名状态为 **配置中**。右侧 **CNAME配置向导** 已经给出记录值，点 **阿里云DNS控制台**（域名在其它服务商解析的，去对应控制台加记录）。

   ![域名管理：新域名「待配置」，右侧为 CNAME 配置向导](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261202135410870.png)

2. 在云解析 DNS 对应域名的 **解析设置** 里点 **添加记录**：记录类型 **CNAME**，主机记录填域名前缀（`test`），记录值填 CDN 给的 CNAME，其它保持默认，点确定。

   ![云解析 DNS 添加 CNAME 记录](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261202135242952.png)

   同一主机记录下 CNAME 不能和 A 记录共存；该前缀已有 A 记录的话，先删除或换一个前缀。

3. 解析生效需要 5–10 分钟。回到域名管理，**CNAME 状态** 变为 **已配置**、状态变为 **正常运行** 即完成。

   ![CNAME 状态变为「已配置」](https://official-oss.oss-cn-hongkong.aliyuncs.com/docs/20261202135222345.png)

## 五、正式使用前还要做的两件事

- **开 HTTPS**：项目配置里的 CDN 域名带 `https://`，新域名默认未开启。在 **域名管理 → 管理 → HTTPS 配置** 里申请或上传证书后开启。
- **私有 Bucket 回源**：`test-dev-oss`、`official-oss` 都是私有桶，需在 **域名管理 → 管理 → 回源配置** 里开启「私有 Bucket 回源」，否则回源一律 403。

