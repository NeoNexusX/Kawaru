# HPC 任务调用说明（后端接入）

一个容器运行一个任务，后端按业务流程向 E-HPC INSTANT 提交对应命令。

## 1. 镜像地址与运行环境

E-HPC INSTANT 同地域 VPC 固定使用：

```bash
IMAGE='crpi-y6a776c9l4k3agmh-vpc.cn-hongkong.personal.cr.aliyuncs.com/kawaru/sxo:latest'
```

本地或公网调试将域名中的 `-vpc.cn-hongkong` 改为 `.cn-hongkong`。镜像更新后会平滑切到 `latest`，后端正常升级无需修改镜像地址。

- 拉取凭证填在 `Container.ImageRegistryOptions`
- 运行平台为 `linux/amd64`，CPU 需支持 AVX2（`x86-64-v3`）
- 在 INSTANT 中，将 `python` 与脚本路径放入 `Command`，其余参数逐项放入 `Arg`，例如：

```json
{
  "Command": ["python", "/app/clustering_umap_kmeans.py"],
  "Arg": ["--run-id", "123", "--source-zarr-path", "processed/123.zarr"]
}
```

## 2. 环境变量与 OSS 凭证

### 必填（所有任务）

| 变量 | 说明 |
| --- | --- |
| `OSS_BUCKET_NAME` | 输入、输出和 manifest 所在的 bucket 名 |
| `OSS_ENDPOINT_URL` | 容器可达的 OSS endpoint（VPC 内如 `https://oss-cn-hongkong-internal.aliyuncs.com`） |
| `ALIBABA_CLOUD_ACCESS_KEY_ID` | STS 临时凭证 AccessKeyId |
| `ALIBABA_CLOUD_ACCESS_KEY_SECRET` | STS 临时凭证 AccessKeySecret |
| `ALIBABA_CLOUD_SECURITY_TOKEN` | STS 临时凭证 SecurityToken（INSTANT 长 token 见下） |

- **INSTANT 长 token 拆法**：按每段 ≤ 256 字符拆为 `OSS_TOKEN_0`、`OSS_TOKEN_1`……（从 0 连续编号），省略 `ALIBABA_CLOUD_SECURITY_TOKEN`，容器启动时自动拼回。注意 INSTANT 单任务最多 20 个环境变量。
- **STS 权限**：需覆盖输入读取（Zarr UMAP 需列举源 Zarr）、输出前缀读写删（用于发布与失败清理）以及 manifest 写入；有效期需覆盖排队与执行全程。

### 常用可选变量

| 变量 | 适用任务 | 说明 |
| --- | --- | --- |
| `MEMORY_LIMIT_MB` | Zarr UMAP、`feature` 预览 | 传入实际分配内存（MiB，如 8 GiB 填 `8192`）；未设时读 cgroup，读不到按 `2048` |
| `OSS_RESULTS_PREFIX` | 全部 | 自定义 manifest 前缀（bucket 内相对 key），替换第 5 节默认路径首段 |
| `HPC_ATTEMPT_ID` | 全部 | 执行标识（1–128 字符），写入 manifest、回调与日志；同一业务 ID 重跑时可指定核对 |
| `CALLBACK_TOKEN` | 全部 | 回调请求头 `X-FC-Token` 的值 |
| `UMAP_FULL_MATRIX_MB` | Zarr UMAP、`feature` 预览 | 正整数固定拟合矩阵预算（MiB）；自动选机时请留空 |
| `UMAP_VERBOSE` | Zarr UMAP、`feature` 预览 | 默认开启诊断日志，设为 `0` 关闭 |

## 3. 四个任务的启动命令

所有路径均为 **bucket 内相对 key**。前三个任务读取同目录、同名的 `.imzML` 和 `.ibd`（原始转换与预览可用 `--ibd-path` 指定配对文件）。

> **重要**：原始转换、上传后预览、预处理**每次运行必须使用独占的空输出目录**（发布前会清空目标目录，预处理失败时可能清理整个输出目录）。Zarr UMAP 直接写回源 Zarr 的 `analysis/umap`，**禁止并发写入同一 Zarr**。

```bash
# 1. 原始转换（imzML/ibd → Zarr）
python /app/imz_to_zarr.py \
  --run-id 101 --imzml-path inputs/sample.imzML --output-path raw/101.zarr

# 2. 上传后预览（默认 mode=feature：满足条件生成 UMAP/TIC/随机离子图，否则仅生成 TIC；mode=tic 仅生成 TIC）
python /app/imzml_preview.py \
  --file-id 102 --imzml-path inputs/sample.imzML --image-dest images/102 --mode feature

# 3. 预处理（支持 baseline_correction / noise_reduction / normalization / peak_pick / peak_align，
#    各字段填 {} 启用默认参数、省略则跳过；INSTANT 中整个 JSON 字符串占一个 Arg）
python /app/algorithm_processing.py \
  --run-id 123 --imzml-path inputs/sample.imzML --output-path processed/123.zarr \
  --config-json '{"baseline_correction":{},"normalization":{}}'

# 4. Zarr UMAP（仅支持共享 m/z 轴的 continuous Zarr，结果写回源 Zarr 的 analysis/umap）
python /app/clustering_umap_kmeans.py \
  --run-id 123 --source-zarr-path processed/123.zarr
```

## 4. Zarr UMAP 选机公式

提交端读取源 Zarr 的 `axes/coordinates` 与 `axes/mz` 的 `shape[0]`，得到总光谱数 `N` 和共享特征数 `F`。

- **系统盘**：作业会下载源 Zarr（默认跳过 `ion_image/intensity` 数据块）到本地 `/tmp`，系统盘建议至少分配 `ceil(max(100, 需下载大小_GiB + 20))` GiB（留出系统、镜像及结果余量）。
- **内存变量**：选定规格后必须通过环境变量 `MEMORY_LIMIT_MB` 传入实际分配内存（MiB，如 8 GiB 填 `8192`），否则容器在 INSTANT 中读不到 cgroup 限制时会按 `2048` 兜底。

```text
r_row     = 4 * F / 2^20                                   # 单条 float32 光谱大小（MiB）
M         = N * r_row                                      # 完整 float32 矩阵大小（MiB）
A         = 1024 if R <= 4096 else (2048 if R <= 8192 else 4096)  # R 为候选内存（MiB）
M_a       = min(A, N) * r_row                              # 初始化锚点子矩阵大小（MiB）
k_a       = 4.25 if N <= A else 5.25
E_sq8     = max(0.50 * M, min(N, 50000) * r_row) if 512 <= F <= 65793 else 0

P_NN      = 1400 + 3 * N / 1024 + 2.05 * M + E_sq8
P_anc     = 1400 + N / 1024 + 1.05 * M + k_a * M_a
Peak_full = max(P_NN, P_anc)                               # 预测全量峰值内存（MiB）
```

按每档内存 `R` 分别计算锚点上限和全量峰值，选满足 `Peak_full <= 0.95 × R` 的最便宜一档，同价优先更多 vCPU。所有规格均不满足时选最大档 `128 GiB`。

容器按实际内存优先全量，超出预算才抽样。抽样时在 1,400 MiB 基础上额外预留 512 MiB，再按近邻搜索、初始化和 transform 三阶段的最大值确定拟合行数。显式设置 `UMAP_FULL_MATRIX_MB` 会覆盖自动拟合行数，锚点上限仍按内存分档。

128 GiB（`R = 131,072 MiB`，可用上限 `124,518 MiB`）全量上限参考：

| 特征数 `F` | 最大全量像素数 `N` | 最大全量 float32 矩阵 |
| --- | ---: | ---: |
| 200 | 27,397,920 | 20,903 MiB（20.41 GiB） |
| 1,000 | 9,727,169 | 37,106 MiB（36.24 GiB） |
| 5,000 | 2,387,538 | 45,539 MiB（44.47 GiB） |
| 43,000 | 292,296 | 47,946 MiB（46.82 GiB） |
| 74,749 | 209,571 | 59,758 MiB（58.36 GiB） |

## 5. 查看结果、回调与退出码

任务结束时向 OSS 写入 `manifest.json`（成功看 `is_success: true`，失败看 `error_type` / `error_message`），若配置了对应回调变量还会 POST JSON（附 `X-FC-Token`，最多重试 2 次）：

| 任务 | 默认 manifest 路径 | 可选回调地址变量 |
| --- | --- | --- |
| 原始转换 | `hpc-imz-to-zarr/<run_id>/manifest.json` | `RAW_CONVERT_FC_CALLBACK_URL` |
| 上传后预览 | `hpc-preview/<mode>/<file_id>/manifest.json` | `FEATURE_FC_CALLBACK_URL` 或 `TIC_FC_CALLBACK_URL` |
| 预处理 | `hpc-algorithm/<run_id>/manifest.json` | `ALGORITHM_FC_CALLBACK_URL` |
| Zarr UMAP | `hpc-clustering/<run_id>/manifest.json` | `CLUSTERING_FC_CALLBACK_URL` |

常见退出码（建议关闭整单自动重试，按 `JobId` 与 manifest 核对终态）：

| 退出码 | 含义 |
| --- | --- |
| `0` | 输出与成功 manifest 均已提交 |
| `2` | 输入读取、计算或发布失败（业务错误） |
| `3` | 输出已写完，但 manifest 上传失败或超时未确认，重跑前须先核对 OSS 输出 |
| `64` | 参数、JSON 配置或环境变量校验失败 |
| `124` | 外层 OSS 下载/上传超时 |
| `130` / `137` / `143` | 收到 `SIGINT` / `SIGKILL`（如 OOM）/ `SIGTERM` |
