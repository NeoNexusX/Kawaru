# HPC 镜像使用说明

每个批处理作业运行下表中的一个任务，后端按业务流程分别提交。

| 任务 | 输入 | 输出 | 容器启动命令 |
| --- | --- | --- | --- |
| 原始转换 | imzML / ibd | 新 Zarr，不启用预处理算法 | `python /app/imz_to_zarr.py <参数>` |
| 上传后预览 | imzML / ibd | TIC JPEG 图，满足第 4 节条件时同时生成 UMAP 和随机离子图 | `python /app/imzml_preview.py <参数>` |
| 预处理 | imzML / ibd | 算法处理后的新 Zarr | `python /app/algorithm_processing.py <参数>` |
| Zarr UMAP | Zarr | 分析结果写回源 Zarr | `python /app/clustering_umap_kmeans.py <参数>` |

首次接入时，创建对应的 run 或 file 记录，按第 1、2 节配置镜像、命令和 OSS 凭证。提交后保存 `JobId`，按第 7 节读取结果。

## 1. 启动镜像

四个任务共用[正式镜像构建流程](../.github/workflows/hpc-image.yml)。将下方的 `<commit>` 替换为已成功构建并发布的 40 位提交号，再将完整地址填入 E-HPC INSTANT 的 `Container.Image`。使用与所选镜像同一提交的说明核对命令和内存预算。

E-HPC INSTANT 同地域 VPC 使用：

```bash
IMAGE='crpi-y6a776c9l4k3agmh-vpc.cn-hongkong.personal.cr.aliyuncs.com/kawaru/sxo:sha-<commit>'
```

本地或公网环境使用：

```bash
IMAGE='crpi-y6a776c9l4k3agmh.cn-hongkong.personal.cr.aliyuncs.com/kawaru/sxo:sha-<commit>'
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

### 单节点资源选择

原始转换、上传后预览和预处理可按配对 `.ibd` 的大小 `D` 选档。系统盘建议至少分配 `ceil(max(100, 2 × D))` GiB，并核对本地输出和中间文件所需空间。

| D（GiB） | vCPU | 内存（GiB） |
| --- | ---: | ---: |
| 0 < D ≤ 2 | 4 | 4 |
| 2 < D ≤ 20 | 8 | 8 |
| 20 < D ≤ 200 | 16 | 16 |

Zarr UMAP 按源前缀下对象总大小检查 80 GiB 输入上限，建议使用 100 GiB 系统盘。按第 6 节的未压缩矩阵大小选择内存。Zarr UMAP 和 `feature` 预览均应通过 `MEMORY_LIMIT_MB` 传入实际分配内存。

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
| `MEMORY_LIMIT_MB` | Zarr UMAP、上传后预览 feature 模式 | 传入实际分配的内存，单位 MiB，例如 8 GiB 填 `8192`。未设时读取 cgroup 配额，读不到按 `2048` 处理 |
| `UMAP_FULL_MATRIX_MB` | Zarr UMAP、上传后预览 feature 模式 | 正整数会直接固定拟合矩阵预算（MiB），跳过全量和抽样预算判断。自动选机时请留空 |
| `UMAP_VERBOSE` | Zarr UMAP、上传后预览 feature 模式 | 默认开启 UMAP 诊断日志，每 30 秒记录 CPU、内存和调用栈。设为 `0` 关闭 |
| `OSS_DOWNLOAD_EXCLUDE_ARRAYS` | UMAP | 默认 `ion_image/intensity`，跳过该数组的数据块以减少下载，仍保留元数据。逗号分隔多个数组路径；设为空字符串则完整下载 |

原始转换、上传后预览和预处理使用本次执行独占的下级目录，例如 `processed/123.zarr` 或 `images/123`。输入和 manifest 应位于输出目录之外。Zarr UMAP 直接写回源 Zarr，同一个源 Zarr 同时只允许一个作业写入。

### 超时与失败清理

`HPC_TIMEOUTS` 只需填写要修改的字段，单位为秒，取值必须为正数。容器没有整单计算超时。

| 字段 | 默认值 | 作用 |
| --- | ---: | --- |
| `transfer` | 60 | 单个上传或下载请求连续无字节进度的时限 |
| `request` | 30 | 单次 HEAD、分页列举、删除等请求的时限 |
| `manifest` | 60 | 提交终态文件的总时限 |
| `callback` | 30 | 回调总时限，含两次尝试及退避 |
| `exit` | 30 | 主流程返回后等待工作进程退出的时限 |
| `terminate` | 10 | 向进程组发出 `SIGTERM` 后等待强制终止的时间 |

可重试的 OSS 请求最多尝试 3 次。发布失败时，监督进程在确认写入进程停止后尝试清理本次独占输出前缀，清理没有单独的总时限。凭证过期或平台强杀可能留下部分文件。重跑前按第 7 节核对平台终态和 manifest。Zarr UMAP 不会自动删除源 Zarr 或回滚已写入的对象。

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
| `feature`，共享 m/z 轴的 continuous 数据，预算支持拟合至少 10% 且不少于 5 条谱 | `preview.jpg` 为 UMAP，`preview_2.jpg` 为 TIC，`preview_3.jpg` 为随机离子图 |
| `feature`，其余情况 | 仅生成 TIC `preview.jpg` |
| `tic`，任意支持的 imzML 数据 | 仅生成 TIC `preview.jpg` |

feature 模式使用第 6 节的公式，根据内存预算计算拟合谱数。manifest 的 `images` 列出实际生成的文件名，`sampling` 记录算出的预算、拟合谱数和采样率。无需计算 UMAP 预算时，`sampling` 为 `null`。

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

### 拟合预算与采样

提交端分别读取 `axes/coordinates/zarr.json` 和 `axes/mz/zarr.json` 的 `shape[0]`，得到总谱数 `N` 和共享特征数 `P`。设候选内存为 `R` MiB。

```text
完整 float32 矩阵（字节） = N × P × 4
全量预算 F（MiB） = max(0, floor((R × 0.95 − 1300) / 2.55))
抽样预算 S（MiB） = min(F, max(0, floor((R × 0.95 − 1200) / 3.25)))
```

1. **提交端仅按全量预算选机。** 从满足 `N × P × 4 ≤ F × 2^20` 的规格中选择小时价最低的一档，同价时优先更多 vCPU。所有规格均不满足时选择 16 vCPU / 128 GiB。
2. **容器按实际内存重新判断。** 全量预算足够时拟合全部谱，否则拟合 `floor(S × 2^20 / (4 × P))` 条谱，再分批映射剩余谱。采样率为拟合谱数除以 `N`。

例如 128 GiB 内存的全量预算为 48,320 MiB，超过时抽样拟合最多 37,944 MiB。预算不足 5 条谱时 Zarr UMAP 会报错。`feature` 预览另有第 4 节的最低采样率要求。成功后从 manifest 的 `sampling` 读取实际决策，从 `peak_rss_mib` 读取进程峰值。

分析结果增量写回**源 Zarr 的同一 OSS 前缀**。不要对同一 Zarr 并发写入；需要保留原数据时先制作副本。上传失败可能留下部分写回结果。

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
