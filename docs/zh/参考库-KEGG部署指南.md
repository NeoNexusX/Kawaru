# KEGG 部署指南

本文说明 KEGG 参考数据在服务器上的上线、更新和排障。接口用法见 [KEGG 接口指南](参考库-KEGG接口指南.md)，HMDB 见 [HMDB 部署指南](参考库-HMDB部署指南.md)。两者用同一套机制，操作方式一样。

## 1. 工作方式

```
服务器 data/refdb/kegg-<版本>/                     部署时 migrate 容器                 app 容器
 ├── kegg.sqlite（11 张表）  ───── 导入 ─────>  参考库 kawaru_refdb（11 张 kegg_ 表）<── 查询 ──┐
 ├── manifest.json（版本号）                                                                   │
 └── raw/image/pathway/*.png  <───────────────────────── 读文件（通路图）──────────────────────┘
```

- `kegg.sqlite` 的 11 张表原样导入独立的参考库 `kawaru_refdb`，库里的表名加 `kegg_` 前缀：化合物、反应、通路、通路图索引、BRITE 层级与节点，以及 4 张关联表。通路图 PNG 不入库，接口直接从磁盘读。
- 版本号取自 `manifest.json`（`kegg.sqlite` 的 meta 里没有版本号），必须和目录名 `kegg-<版本>` 一致。
- 每次部署时，`migrate` 容器先升级业务库，再运行 `python -m tools.refdb_sync`：
  - 自动建库建表，把 `data/refdb/` 下最新的 `kegg-<版本>/` 导入，再一次性原子切换。
  - 库里的版本号和表结构都没变就直接跳过。
  - 同步失败只打印提示，不阻塞部署，参考库保持原样。
- 导入前会做完整校验，任何一项不通过都不写库：
  - `manifest.json` 的 dataset 和版本号。
  - 11 张表的列结构。
  - 每张表的行数与 meta 里记录的一致。
  - 引用完整性（外键）。
  - ID 格式、字段长度。
  - 588 张通路图逐张核对大小和 sha256。
- 参考库不归 Alembic 管，也不在 CD 的数据库备份范围里，随时可以从磁盘上的数据重建。

## 2. 数据包

```
kegg-2026-11-18/                    目录名 = kegg-<版本>，版本必须等于 manifest.json 里的 version
├── kegg.sqlite                     化合物 19,692 / 反应 12,560 / 通路 588 / BRITE 46 棵、275,107 个节点
├── manifest.json、schema.sql
├── CHECKSUMS.sha256                每个文件的 sha256
└── raw/
    ├── image/pathway/map00010.png …   588 张通路图，约 79 MB —— 必须有
    └── get/、list_*.tsv、link_*.tsv … 抓取时的原始数据 —— 接口用不到，可以不拷
```

整个目录约 580 MB。本地 `dbexample/` 已被 git 和 docker 忽略，数据不会进仓库，也不会进镜像。

## 3. 首次上线（dev、prod 各做一次）

**第 1～3 步：放数据。**

```bash
export ENV_NAME=dev   # 或 prod
mkdir -p /opt/kawaru-${ENV_NAME}/data/refdb && cd /opt/kawaru-${ENV_NAME}/data/refdb

# 1) 先拷到以 _ 开头的临时目录：同步只认字母或数字开头的目录，拷到一半不会被导入
rsync -a --info=progress2 <本机路径>/kegg-2026-11-18/ ./_kegg-2026-11-18/

# 2) 校验文件。只拷了部分 raw/ 时加 --ignore-missing，否则没拷的文件会报缺失。
#    通路图在导入时还会再核对一遍 sha256
(cd _kegg-2026-11-18 && sha256sum -c --quiet --ignore-missing CHECKSUMS.sha256)

# 3) 容器以 uid 1000 只读访问，先保证可读，再改成正式目录名
chmod -R a+rX _kegg-2026-11-18
mv _kegg-2026-11-18 kegg-2026-11-18
```

**第 4 步：导入。**

- 服务器还没部署过含参考库功能的代码：下次 push `dev` / `main` 时，CD 会自动导入。
- 已经部署过：可以立即手动同步一次，不必等下次部署。先按 [部署指南](部署指南.md) 第 5 节 `export APP_IMAGE`，然后：

```bash
cd /opt/kawaru-${ENV_NAME}
docker compose -f docker-compose.${ENV_NAME}.yml -p kawaru-${ENV_NAME} run --rm migrate \
  python -m tools.refdb_sync --dataset kegg
```

**第 5 步：确认。**

- 输出里依次出现各张表写入的行数，最后一行是 `✅ [kegg] 导入完成：版本 2026-11-18，共 411132 行，已原子切换`。自动导入时看 CD 日志的 migrate 步骤，手动同步时看命令输出。
- 用登录 token 请求一次接口，返回 JSON 里的 `version` 是新版本即可：

```bash
curl -s -H "Authorization: Bearer <token>" https://<API 域名>/kegg/info/kegg
```

首次导入共约 41 万行，一般一分钟左右。之后版本没变的部署会直接跳过。

## 4. 配置

不需要改配置。配置里的 `refdb` 段全部有默认值：库名 `kawaru_refdb`，数据目录 `/app/data/refdb`。确实要改时，在 `${ENV_NAME}-config.yaml` 里写，写法见 [config_example.yaml](../../config_example.yaml) 末尾。

compose 已把宿主机的 `./data/refdb` 只读挂载给 `app` 和 `migrate`，不需要另外操作。

## 5. 更新版本、回退、重导

- **更新版本**：用构建工具生成新的 `kegg-<新版本>/`，确认 `manifest.json` 的 version 和目录名一致，然后按第 3 节放到服务器上（同样先用 `_` 开头的临时名）。下次部署或手动同步时会自动切到新版本。确认无误后可以删掉旧目录。
- **回退**：把新版本目录改名，加上 `_` 前缀（如 `_kegg-2027-01-05`），再手动同步一次，就会切回剩下目录里版本最新的那个。前提是旧目录还在。
- **重导同一版本**：同步发现版本相同会跳过，需要强制导入：

```bash
docker compose -f docker-compose.${ENV_NAME}.yml -p kawaru-${ENV_NAME} run --rm migrate \
  python -m tools.refdb_sync --dataset kegg --dir /app/data/refdb/kegg-2026-11-18 --yes
```

- **表结构有变化**（代码里改了 `models/kegg_models.py`）：不需要写迁移。部署后同步会发现表结构指纹变了，按新结构自动重建并重新导入。

## 6. 常用命令

以下命令在 `/opt/kawaru-${ENV_NAME}` 下执行，事先需要 `export APP_IMAGE`：

```bash
COMPOSE="docker compose -f docker-compose.${ENV_NAME}.yml -p kawaru-${ENV_NAME}"
$COMPOSE run --rm migrate python -m tools.refdb_sync --dataset kegg --dry-run   # 只看会做什么，不写库
$COMPOSE run --rm migrate python -m tools.refdb_sync --dataset kegg             # 立即同步
$COMPOSE run --rm migrate python -m tools.refdb_sync                            # HMDB 和 KEGG 一起同步
$COMPOSE logs migrate                                                            # 最近一次部署时的同步输出
```

在本地校验数据包（不连库，也不需要配置；本地没有通路图时加 `--skip-file-check`）：

```bash
uv run python -m tools.refdb_sync --dataset kegg --dir dbexample/kegg-2026-11-18 --dry-run --skip-file-check
```

## 7. 故障排查

| 现象 | 原因 | 处理 |
|---|---|---|
| 接口返回 503 `KEGG database is not loaded` | 还没导入，或者同步失败了 | 查看 migrate 输出里 `[kegg]` 开头的行，修好后手动同步 |
| 接口返回 404 `KEGG pathway image missing`，app 日志里有 `kegg image missing on disk` | 库里有记录，磁盘上没有图 | 补拷 `raw/image/pathway/`；正常情况下导入时就会拦住 |
| 同步报 `缺少通路图`、`通路图大小不符` 或 `通路图 sha256 不符` | 图没拷全或者文件损坏 | 重新拷贝 `raw/image/pathway/` |
| 同步报 `目录版本 … 与 manifest.version … 不一致` | 目录名写错了 | 改成 `kegg-<manifest 里的 version>` |
| 同步报 `源表 X 实际 N 行，与 meta.X_count 不符`、`引用完整性校验失败` 或 `ID 格式不符合` | 数据包本身有问题 | 用构建工具重新生成，并先在本地跑一遍校验 |
| 同步报 `源表 X.Y 最长 N，超过目标列宽 M` | 新版本数据的某个字段变长了 | 在 `models/kegg_models.py` 里调大对应列宽后重新发版，不用写迁移 |
| 同步报 `… 下没有可导入的版本目录` | 目录名不符合 `kegg-<版本>`，还带着 `_` 前缀，或者缺 `kegg.sqlite` | 检查目录名和文件 |
| 同步报 Permission denied | 容器（uid 1000）读不到文件 | `chmod -R a+rX /opt/kawaru-${ENV_NAME}/data/refdb` |
| 同步报 `另一个参考库导入正在进行` | 手动同步和部署中的 migrate（或另一个手动同步）撞上了；后来的那个直接放弃，库不受影响 | 等正在进行的导入结束，需要时再手动同步一次 |

## 8. 授权提醒

KEGG 数据包的 manifest 写明：学术用途可通过 REST 获取，商业使用或再分发需要授权（Kanehisa Laboratories）。接口目前要求登录才能访问；正式对外提供前，请先确认授权情况。
