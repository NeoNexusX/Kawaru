# HPC 镜像维护与发布流程

面向镜像维护侧。业务后端固定拉取 `:latest`，日常迭代分 **构建测试** 和 **晋升正式** 两步，测试期不会影响线上。

## 日常 4 步流程

### 1. 修改代码并提交
修改 `HPC/scripts/`、`HPC/image/requirements.txt` 或 `HPC/image/Dockerfile`，提交到分支。

### 2. 触发构建测试镜像
强制移动并推送 `test_container` 标签，触发 GitHub Actions [HPC Image](../.github/workflows/hpc-image.yml)：

```bash
git tag -f test_container
git push -f origin test_container
```

构建通过（含 `--warm-up` 与各脚本 `--help` 冒烟）后，会同时推送到 ACR：
- `kawaru/sxo:test_container`（测试浮动标签）
- `kawaru/sxo:sha-<40位提交号>`（不可变归档标签）

> 此步骤**不会修改 `:latest`**，线上后端不受影响。

### 3. 测试镜像
用 `test_container`（或具体的 `sha-<40位提交号>`）在 E-HPC INSTANT / 本地验证。有问题就继续修改代码并重复第 2 步。

### 4. 标记为正式镜像（晋升 `:latest`）
测试确认无问题后，将已验证的镜像晋升为 `:latest`（不重新构建，直接复用 ACR 中已有层，几秒完成）。任选其一：

- **方式 A（推荐，git tag）**：在通过测试的那次提交上推送 `release_container` 标签，触发 [HPC Image Promote](../.github/workflows/hpc-image-promote.yml)：
  ```bash
  git tag -f release_container
  git push -f origin release_container
  ```
  Workflow 会自动将该提交对应的 `sha-<40位提交号>` 镜像打上 `latest` 标签；若该提交尚未经过第 2 步构建，会直接报错拦截。

- **方式 B（GitHub Actions 手动触发）**：在 GitHub 打开 `Actions → HPC Image Promote → Run workflow`，填入要晋升的已有标签（默认 `test_container`，也可填具体 `sha-<40位提交号>`）。

## 线上回滚

无需重打镜像、无需后端改配置：
1. 从历史正常作业的日志或 `manifest.json` 的 `image_git_sha` 字段查出目标 40 位提交号。
2. 在 GitHub 打开 `Actions → HPC Image Promote → Run workflow`，`source_tag` 填入 `sha-<旧的40位提交号>` 执行即可把 `:latest` 秒级切回旧版本。

## 注意事项
- 仅**向后兼容**的改动（修 bug、调内存预算、算法内部优化）可直接晋升 `:latest`。
- 若修改了命令行参数、回调结构或 `manifest.json` 字段，需提前与后端对齐发版节奏后再晋升。
