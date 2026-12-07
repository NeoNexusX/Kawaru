# HPC 镜像使用说明

**已有 HPC 接入时，通常只需将作业的 `Image` 换成第 1 节的新地址。** 四个任务的启动命令、必填参数、OSS 凭证传法、回调 URL 和默认 manifest 路径沿用原配置。升级时确认输出使用独占的下级目录（如 `processed/123.zarr`），并在失败处理里识别新增的 IO 超时退出码 `124`。

每个批处理作业运行下表中的一个任务，后端按业务流程分别提交。

| 任务 | 输入 | 输出 | 容器启动命令 |
| --- | --- | --- | --- |
| 原始转换 | imzML / ibd | 新 Zarr，不启用预处理算法 | `python /app/imz_to_zarr.py <参数>` |
| 上传后预览 | imzML / ibd | UMAP、TIC、随机离子 JPEG 图，具体按模式决定 | `python /app/imzml_preview.py <参数>` |
| 预处理 | imzML / ibd | 算法处理后的新 Zarr | `python /app/algorithm_processing.py <参数>` |
| Zarr UMAP | Zarr | 分析结果写回源 Zarr | `python /app/clustering_umap_kmeans.py <参数>` |

首次接入时，创建对应的 run 或 file 记录，按第 1、2 节配置镜像、命令和 OSS 凭证。提交后保存 `JobId`，按第 7 节读取结果。

## 1. 启动镜像

四个任务共用以下镜像。提交 E-HPC INSTANT 批处理作业时，将对应地址填入 `Container.Image`。

E-HPC INSTANT 同地域 VPC 使用：

```bash
IMAGE='crpi-y6a776c9l4k3agmh-vpc.cn-hongkong.personal.cr.aliyuncs.com/kawaru/sxo:sha-da52b5ec334bbcc8cf0e4b385ee67f36a885905f'
```

本地或公网环境使用：

```bash
IMAGE='crpi-y6a776c9l4k3agmh.cn-hongkong.personal.cr.aliyuncs.com/kawaru/sxo:sha-da52b5ec334bbcc8cf0e4b385ee67f36a885905f'
```

在 `Container.ImageRegistryOptions` 配置私有仓库的镜像拉取凭证。运行环境为 `linux/amd64`，CPU 需兼容 `x86-64-v3`（AVX2）。镜像以 UID `10001` 运行，工作目录需允许该用户写入，系统盘需容纳输入、输出及中间文件。

在 E-HPC INSTANT 的 `Container` 配置中，将 `python` 和脚本路径放入 `Command`，其余参数逐项放入 `Arg`。例如 Zarr UMAP 的命令配置如下。

```json
{
  "Command": ["python", "/app/clustering_umap_kmeans.py"],
  "Arg": ["--run-id", "123", "--source-zarr-path", "processed/123.zarr"]
}
```

第 3–6 节提供四个任务的 Docker 命令，可按上例填入 INSTANT。JSON 参数占一个 `Arg`，填入 JSON 原文即可。所有数据路径均使用 **bucket 内相对 key**，例如 `inputs/sample.imzML`。

## 2. 注入环境变量

INSTANT 作业通过 `Container.EnvironmentVars` 注入以下变量。

### 所有任务必填

| 变量 | 说明 |
| --- | --- |
| `OSS_BUCKET_NAME` | 输入、输出和 manifest 所在的 bucket 名 |
| `OSS_ENDPOINT_URL` | 容器可达的 OSS endpoint，例如 `https://oss-cn-hongkong-internal.aliyuncs.com` |
| `ALIBABA_CLOUD_ACCESS_KEY_ID` | STS 临时凭证的 AccessKeyId |
| `ALIBABA_CLOUD_ACCESS_KEY_SECRET` | 同次 STS 临时凭证的 AccessKeySecret |
| `ALIBABA_CLOUD_SECURITY_TOKEN` | 同次 STS 临时凭证的 SecurityToken；INSTANT 中按下述方式分块传入 |

STS 凭证由后端提供，容器不会申请或刷新，有效期需覆盖排队和整个任务执行时间。按任务授予以下 OSS 权限：

| 范围 | 所需权限 |
| --- | --- |
| 所有任务的输入 | 读取对象；Zarr UMAP 还需列举源 Zarr 前缀 |
| 原始转换、上传后预览、预处理的输出前缀 | 写入、列举、删除对象，用于发布结果和失败清理 |
| Zarr UMAP 的源 Zarr 前缀 | 写入分析结果 |
| manifest 前缀 | 写入终态 JSON；后端需有读取权限 |

**INSTANT 的长 token 传法：**按每段不超过 256 字符拆成 `OSS_TOKEN_0`、`OSS_TOKEN_1`……，从 0 连续编号，不设置 `ALIBABA_CLOUD_SECURITY_TOKEN`。脚本启动后自动按顺序拼接。若同时设置了非空的完整 token，脚本优先使用完整 token。分块也占环境变量名额，提交时注意 INSTANT 的 20 个环境变量总数限制。

例如，本地 Docker 可使用一个 `job.env` 文件注入完整 token：

```dotenv
OSS_BUCKET_NAME=your-bucket
OSS_ENDPOINT_URL=https://oss-cn-hongkong-internal.aliyuncs.com
ALIBABA_CLOUD_ACCESS_KEY_ID=STS.<temporary-id>
ALIBABA_CLOUD_ACCESS_KEY_SECRET=<temporary-secret>
ALIBABA_CLOUD_SECURITY_TOKEN=<temporary-token>
```

endpoint 必须在容器网络中可达；在 VPC 外运行时应使用对应公网 endpoint。

### 可选

| 变量 | 适用任务 | 默认值 / 作用 |
| --- | --- | --- |
| `OSS_RESULTS_PREFIX` | 全部 | 自定义 manifest 前缀，传入 bucket 内相对 key（如 `hpc-clustering/123-a1`）。默认路径见第 7 节 |
| `WORK_ROOT` | 全部 | 本地工作目录父目录，默认 `/tmp`；自定义时使用作业临时存储上可写的绝对路径 |
| `HPC_ATTEMPT_ID` | 全部 | 执行标识，1–128 字符，写入 manifest、回调和日志。默认由容器生成；同一业务 ID 重跑时可由后端指定并核对 |
| `HPC_TIMEOUTS` | 全部 | 默认超时自动生效。需要调整时传 JSON 对象，例如 `{"transfer":60,"request":30}`，单位为秒 |
| `RAW_CONVERT_FC_CALLBACK_URL` | 原始转换 | 完整回调 URL；不设则不回调。沿用 FC 原始转换回调配置，可接主服务 `/callback/algorithm_callback` |
| `PUBLISH_MAX_WORKERS` | 原始转换、上传后预览 | OSS 上传线程数，默认 `8`，必须为正整数，通常无需修改 |
| `FEATURE_FC_CALLBACK_URL` | 上传后预览 feature 模式 | 完整回调 URL；不设则不回调。沿用 FC 变量名，当前主服务对应路由为 `/callback/umap_callback` |
| `TIC_FC_CALLBACK_URL` | 上传后预览 tic 模式 | 完整回调 URL；不设则不回调。主服务路由为 `/callback/tic_callback` |
| `ALGORITHM_FC_CALLBACK_URL` | 预处理 | 完整回调 URL；不设则不回调。主服务路由为 `/callback/algorithm_callback` |
| `CLUSTERING_FC_CALLBACK_URL` | UMAP | 完整回调 URL；不设则不回调。主服务路由为 `/callback/clustering_callback` |
| `CALLBACK_TOKEN` | 全部 | 回调请求头 `X-FC-Token` 的值，接主服务时须与其 `FC_CALLBACK_TOKEN` 一致 |
| `MEMORY_LIMIT_MB` | Zarr UMAP、上传后预览 feature 模式 | 实际申请的内存，单位 MiB，例如 8 GiB 填 `8192`。建议显式注入；未设时读取 cgroup 配额，读不到按 `2048` 处理 |
| `UMAP_FULL_MATRIX_MB` | UMAP | 拟合矩阵预算，单位 MiB；正整数时覆盖自动预算，未设或非正值时按内存自动计算。不是容器总内存限制，通常无需设置 |
| `OSS_DOWNLOAD_EXCLUDE_ARRAYS` | UMAP | 默认 `ion_image/intensity`，跳过该数组的数据块以减少下载，仍保留元数据。逗号分隔多个数组路径；设为空字符串则完整下载 |

原始转换、上传后预览和预处理使用本次执行独占的下级目录，例如 `processed/123.zarr` 或 `images/123`。输入和 manifest 应位于输出目录之外。Zarr UMAP 直接写回源 Zarr，同一个源 Zarr 同时只允许一个作业写入。

超时默认值和失败清理细节见 [HPC 超时与资源回收策略](timeout-strategy-review.md)。

## 3. 原始转换命令

```bash
docker run --rm --env-file job.env "$IMAGE" \
  python /app/imz_to_zarr.py \
  --run-id 123 \
  --imzml-path 'inputs/sample.imzML' \
  --output-path 'raw/123.zarr' \
  --metadata-json '{"source":"hpc"}'
```

| 参数 | 说明 |
| --- | --- |
| `--run-id` | 必填，正整数；启用回调时对应已有的原始转换 run 记录 |
| `--imzml-path` | 必填，源 `.imzML` 文件在 bucket 内的相对 key |
| `--ibd-path` | 可选，源 `.ibd` 文件的相对 key；默认按 imzML 同目录同名推导 |
| `--output-path` | 必填，本次任务独占的相对 `.zarr` 前缀，可带尾部 `/` |
| `--metadata-json` | 可选，写入 Zarr 的附加元数据 JSON 对象，默认 `{}` |

continuous 输入输出 `ion_image_zarr`，其他输入输出 `spectra_zarr`，并计算平均谱和 TIC。

**发布前会清空整个输出前缀，发布失败会尝试清理部分输出。** 输出前缀必须由本次任务独占，不能包含输入、已有数据或 manifest，也不能并发写入。完整输出发布后才上报成功。

## 4. 上传后预览命令

直接读取原始 imzML/ibd：

```bash
docker run --rm --env-file job.env "$IMAGE" \
  python /app/imzml_preview.py \
  --file-id 123 \
  --imzml-path 'inputs/sample.imzML' \
  --image-dest 'images/<public_id>/' \
  --mode feature
```

| 参数 | 说明 |
| --- | --- |
| `--file-id` | 必填，源文件的正整数 ID；用于回调和 manifest，不是处理 run ID |
| `--imzml-path` | 必填，源 `.imzML` 在 bucket 内的相对 key |
| `--ibd-path` | 可选，源 `.ibd` 的相对 key；默认按 imzML 同目录同名推导 |
| `--image-dest` | 必填，本次任务独占的图片目录相对 key，可带尾部 `/` |
| `--mode` | 可选，默认 `feature`；`tic` 仅生成 TIC 图 |

| 模式 / 输入 | 图片目录内的输出 |
| --- | --- |
| `feature`，continuous 且内存预算支持拟合至少 10% 谱（不少于 5 条） | `preview.jpg` 为 UMAP，`preview_2.jpg` 为 TIC，`preview_3.jpg` 为随机离子图 |
| `feature`，其余情况 | 降级仅生成 TIC `preview.jpg` |
| `tic`，任意支持的 imzML 数据 | 仅生成 TIC `preview.jpg` |

feature 模式的 UMAP 固定抽样 10% 的谱拟合，再映射全部谱生成预览图；需按数据量分配内存，不使用 Zarr UMAP 的自动内存预算。

**发布前会清空图片目录，发布失败会尝试清理部分图片。** 目录必须由本次任务独占，不能包含输入、已有数据或 manifest，也不能并发写入。任一绘图失败按整个任务失败上报。feature 即使降级为 TIC，仍回调 `FEATURE_FC_CALLBACK_URL`；只有 `--mode tic` 使用 `TIC_FC_CALLBACK_URL`。

## 5. 预处理命令

```bash
docker run --rm --env-file job.env "$IMAGE" \
  python /app/algorithm_processing.py \
  --run-id 123 \
  --imzml-path 'inputs/sample.imzML' \
  --config-json '{"baseline_correction":{},"normalization":{},"peak_pick":{}}' \
  --output-path 'processed/123.zarr'
```

| 参数 | 说明 |
| --- | --- |
| `--run-id` | 必填，正整数；启用主服务回调时对应其已有 run 记录 |
| `--imzml-path` | 必填，bucket 内的 `.imzML` key；同目录必须有同名 `.ibd`，例如 `inputs/sample.ibd` |
| `--config-json` | 必填，算法配置 JSON 对象字符串，见下表；传 `{}` 不启用任何算法 |
| `--output-path` | 必填，本次任务独占的 OSS 输出前缀，通常以 `.zarr` 结尾 |
| `--metadata-json` | 可选，写入输出 Zarr 的附加元数据 JSON 对象，例如 `'{"source":"hpc"}'` |

算法按下表顺序执行；字段省略或设为 `null` 表示跳过，设为 `{}` 表示启用默认参数，也可在对象内指定参数：

| 配置字段 | 功能 | 默认方法 / 配置示例 |
| --- | --- | --- |
| `baseline_correction` | 基线校正 | `{"method":"locmin_numba"}` |
| `noise_reduction` | 降噪 | `{"method":"gaussian_numba","window":5}` |
| `normalization` | 归一化 | `{"method":"tic_numba"}` |
| `peak_pick` | 寻峰 | `{"method":"diff","snr":2.0,"width":5}` |
| `peak_align` | 峰对齐 | `{"units":"ppm","binratio":2.0,"min_frequency":0.01}` |

**预处理要求传入本次执行独占的空输出前缀。** 发布过程中失败时，监督进程会在写入进程停止后尝试删除整个 `--output-path/` 下的对象。成功后，完整 Zarr 位于该前缀。

## 6. Zarr UMAP 命令

```bash
docker run --rm --env-file job.env -e MEMORY_LIMIT_MB=8192 "$IMAGE" \
  python /app/clustering_umap_kmeans.py \
  --run-id 123 \
  --source-zarr-path 'processed/123.zarr'
```

此处 `8192` 应与运行环境实际分配的内存一致，设置环境变量本身不会分配内存。

| 参数 | 说明 |
| --- | --- |
| `--run-id` | 必填，正整数；启用主服务回调时对应其已有 run 记录 |
| `--source-zarr-path` | 必填，bucket 内以 `.zarr` 结尾的源数据前缀 |

输入需为 MassFlow 支持的 Zarr 布局，且是共享 m/z 轴的 `continuous` 数据，至少有 5 条谱及非空 m/z 轴。寻峰后未峰对齐的预处理结果不一定满足该条件。

作业按内存预算选择全量或抽样 UMAP，结果增量写回**源 Zarr 的同一 OSS 前缀**，不会生成另一个输出路径。不要对同一 Zarr 并发写入；需要保留原数据时先制作副本。上传失败可能留下部分写回结果。

此命令只将分析结果写回 Zarr，不向 OSS 发布预览 JPEG。需要上传后预览图片时使用第 4 节命令。

## 7. 判断任务结果

完整输出上传或业务失败后，脚本先尝试写入终态文件，再执行可选回调和清理：

```text
原始转换：hpc-imz-to-zarr/<run_id>/manifest.json
上传后预览：hpc-preview/<mode>/<file_id>/manifest.json
预处理：hpc-algorithm/<run_id>/manifest.json
Zarr UMAP：hpc-clustering/<run_id>/manifest.json
```

以上是 `OSS_BUCKET_NAME` 内的相对 key。设置 `OSS_RESULTS_PREFIX` 时替换对应的默认前缀。同一业务 ID 重跑时，使用新的 `OSS_RESULTS_PREFIX` 和 `HPC_ATTEMPT_ID`，并核对结果中的 `attempt_id`。

读取 `is_success` 判断业务结果，失败原因在 `error_type` / `error_message`。转换和预处理的结果位置在 `output_path`，预览在 `image_path`，Zarr UMAP 在 `source_zarr_path`。

| 退出码 | 含义 |
| --- | --- |
| `0` | 输出与成功 manifest 已提交，后续回调或退出异常记入日志 |
| `2` | 输入读取、计算或发布失败（IO 超时见 `124`），终态 manifest 可能未写入 |
| `3` | 输出完整，但 manifest 上传失败或超时未确认；保留输出，需核对本次 manifest，不能直接重算或删除 |
| `64` | 参数、配置 JSON 或必填环境变量校验失败 |
| `124` | 下载、数据上传等外层 IO 超时，业务未完成 |
| `130` / `143` | 分别收到 `SIGINT` / `SIGTERM`，结合平台终态和已有 manifest 核对取消后的结果 |

关闭整单自动重试。缺少 manifest 或准备重跑时，先通过 `JobId` 核对平台终态，再查看容器日志和 OSS 输出。

配置回调 URL 后，脚本 POST JSON，并附带 `X-FC-Token` 请求头：

| 任务 | ID 字段 | 结果字段 |
| --- | --- | --- |
| 原始转换、预处理 | `run_id` | `out_path`（目录，以 `/` 结尾）、`output_size`（字节） |
| 上传后预览 feature / tic | `file_id` | `mode`、`image_path`（目录，以 `/` 结尾） |
| Zarr UMAP | `run_id` | 仅状态，结果位于提交时的源 Zarr |

所有回调均带 `attempt_id`、`is_success`、`error_type`、`error_message`。失败时 `out_path`、`output_size` 或 `image_path` 为 `null`。回调中的目录仍是 bucket 内相对 key，例如 `processed/123.zarr/`。最多尝试 2 次，仅 HTTP `200` 算成功。

现有回调仍可按 `run_id` 或 `file_id` 接收。同一业务 ID 重跑时，按 `attempt_id` 匹配回调，或直接读取本次执行的 manifest。未配置回调或未收到回调时，通过 `JobId` 查询并读取 manifest。



# HPC 作业规格

## 原始转换、上传后预览、预处理

| 输入大小（GiB） | ECS 型号 | vCPU（核） | 内存（GiB） | 系统盘范围（GiB） |
| --- | --- | ---: | ---: | ---: |
| ≤2 | `ecs.c9a.large` / `ecs.c9ae.large` | 2 | 4 | 100 |
| >2 且 ≤20 | `ecs.c9a.xlarge` / `ecs.c9ae.xlarge` | 4 | 8 | 100 |
| >20 且 ≤40 | `ecs.c9a.2xlarge` / `ecs.c9ae.2xlarge` | 8 | 16 | 100 |
| >40 且 ≤80 | `ecs.c9a.2xlarge` / `ecs.c9ae.2xlarge` | 8 | 16 | 100–160 |
| >80 且 ≤120 | `ecs.c9a.4xlarge` / `ecs.c9ae.4xlarge` | 16 | 32 | 161–240 |
| >120 且 ≤160 | `ecs.c9a.4xlarge` / `ecs.c9ae.4xlarge` | 16 | 32 | 241–320 |
| >160 且 ≤200 | `ecs.c9a.4xlarge` / `ecs.c9ae.4xlarge` | 16 | 32 | 321–400 |

## Zarr UMAP

| 输入大小（GiB） | ECS 型号 | vCPU（核） | 内存（GiB） | 系统盘范围（GiB） |
| --- | --- | ---: | ---: | ---: |
| ≤8 | `ecs.c9a.xlarge` / `ecs.c9ae.xlarge` | 4 | 8 | 100 |
| >8 且 ≤20 | `ecs.c9a.2xlarge` / `ecs.c9ae.2xlarge` | 8 | 16 | 100 |
| >20 且 ≤40 | `ecs.c9a.4xlarge` / `ecs.c9ae.4xlarge` | 16 | 32 | 100 |
| >40 且 ≤80 | `ecs.c9a.4xlarge` / `ecs.c9ae.4xlarge` | 16 | 32 | 100–160 |
| >80 且 ≤120 | `ecs.c9a.4xlarge` / `ecs.c9ae.4xlarge` | 16 | 32 | 161–240 |
| >120 且 ≤160 | `ecs.c9a.8xlarge` / `ecs.c9ae.8xlarge` | 32 | 64 | 241–320 |
| >160 且 ≤200 | `ecs.c9a.8xlarge` / `ecs.c9ae.8xlarge` | 32 | 64 | 321–400 |


## 资源策略（已实现）

四个任务按 `ehpc.tasks.<任务>.type` 分两类，各用 `ehpc.strategies.<type>` 的一组参数；候选核数、内存比和单价在 `ehpc.base`。不钉 InstanceTypes，由 INSTANT 按 Cores/Memory 自选规格。

两个数据量：
- 系统盘的数据量 D：计算型 = 输入字节数（imzML+ibd），内存型 = 源 zarr 字节数 / `zarr_per_matrix`。系统盘 = `ceil(max(system_disk_min, system_disk_ratio × D))`，三类计算任务是输入 + 输出，聚类正好等于 zarr 大小。
- 内存型的内存依据是**完整 float32 矩阵** `N × P × 4`：N 取 `axes/coordinates/zarr.json` 的 `shape[0]`，P 取 `axes/mz/zarr.json` 的 `shape[0]`，由后端在提交前读取；读不到直接报错，不提交作业。

### 计算型（原始转换、上传后预览、预处理）

```text
每级 = (范围上限 − 下限) / 最大核数 × 2          # 0–200、16 核 → 25 GiB
核数 = min(8, max(4, 2 × ceil(D / 每级)))        # 4 / 6 / 8 核，起步 4 核，超出范围只封顶
内存 = 核数 × memory_ratios 最小值                 # 1 GiB / 核
```

流式读输入、内存靠 swap 兜底；swap 是否够快需实测。

### 内存型（Zarr UMAP）

先用镜像的预算公式算每个内存规格能 100% 采样的矩阵上限：

```text
可全量采样的矩阵(MiB) = floor((内存 MiB × budget_usable_ratio − budget_overhead_mib) / budget_mib_per_matrix_mib)
```

再在 `核数 × 内存比` 的组合里筛出够全量采样的，按 `核数 × cpu_price + 内存 × memory_price` 取总价最低，同价取核多的；都不够（矩阵超过 43.01 GiB）用最大配置 16 核 / 128G，由镜像按 `MEMORY_LIMIT_MB` 自动抽样。预算常量随镜像版本同步。

单价相等时的典型结果（按矩阵大小；zarr 约为矩阵的 2 倍；区间边界按预算公式连续变化）：

| 矩阵 (GiB) | 资源 | 全量采样 |
| ---: | --- | --- |
| ≤2 | 2 核 / 8G | 是 |
| 4 | 2 核 / 16G | 是 |
| 8–10 | 4 核 / 32G | 是 |
| 12 | 10 核 / 40G | 是 |
| 16 | 14 核 / 56G | 是 |
| 20 | 8 核 / 64G | 是 |
| 24 | 12 核 / 72G | 是 |
| 32 | 12 核 / 96G | 是 |
| 40–43 | 16 核 / 128G | 是 |
| >43 | 16 核 / 128G | 否，镜像抽样 |

### 后端实现

`models/config_models.py` 的 `EhpcBaseSettings` / `EhpcStrategySettings`，`tools/ehpc_client.py` 的 `compute_resources` / `matrix_budget_mib` / `memory_resources` / `plan_resources`，`api_services/processing_service.py` 的 `get_zarr_matrix_bytes`；启动时校验每个任务的 `type` 在 `strategies` 里有对应参数。载荷 `matrix_bytes` 缺失（旧版排队载荷）时回退 `zarr / zarr_per_matrix` 估算并告警。

## 通用策略：

D = data_size：最好写一个 get_data_size（） **ibd+imzml size**  **zarr /2**

Disk = ceil(max(100, 2 × D))

## 计算型策略：

SWAP可能不够快？计算瓶颈在不在swap，需要测试batchsize大小对计算速度有无影响

**这个需要测试下**

SWAP尽可能大一点，提高内存效率

```yaml
ehpc_base:
  cpu_levels: [2, 4, 6, 8, 10, 12, 14, 16]
  memory_ratio: [1，2, 4, 6, 8]
 ehpc_strategy:
   compute:
     input_range_gib: [0, 200]
     system_disk_min: 100
     system_disk_ratio: 2
   memory:
     input_range_gib: [0, 40]
     system_disk_min: 100
     system_disk_ratio: 2
   
```

type分类：

```yaml
# 在各任务现有配置中增加这个字段
raw_convert:
  type: compute

preview:
  type: compute

algorithm:
  type: compute

clustering:
  type: memory
```

计算型策略

配套函数：

```python
def get_compute_resouse(x，x_range):
  	x_range的基本检查 【a大于b】
    coefficient = (x_max - x_min) / max(config.ehpc_base.cpu_levels)
    step = math.ceil(x / (coefficient * 2))
    cpu_cores =2 * max(1, min(4, step))
    return cpu_cores , cpu_cores*config.ehpc-base.memory_ratio[0]
```

内存型策略： 

配套函数2:

```python
def zarr_budget_mib(memory_gib: int) -> int:
    """节点内存下能 100% 采样的 zarr 上限（MiB）。

    镜像预算按未压缩矩阵算；zarr 双份存储，矩阵约为 zarr 的一半，所以乘 2。
    """
    return 2 * max(0, math.floor((memory_gib * 1024 * 0.85 - 815) / 5.2))

def pick_memory_resources(zarr_bytes: int) -> tuple[int, int]:
	"""
	100% 采样前提下单价合计最低的 (vCPU, 内存 GiB)；同价取 CPU 多的。
	超过预算，默认使用最大配置即可
	"""
		zarr_mib = zarr_bytes / 2**20
    candidates = [
        (round(cpu * cpu_price + cpu * ratio * memory_price, 9), cpu, cpu * ratio)
        for cpu in cpu_levels
        for ratio in memory_ratios
        if zarr_budget_mib(cpu * ratio) >= zarr_mib
    ]
    if not candidates:
        cpu = max(cpu_levels)
        return cpu, cpu * max(memory_ratios)
    _, cpu, memory = min(candidates, key=lambda item: (item[0], -item[1]))
    return cpu, memory
```



