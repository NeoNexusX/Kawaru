# HMDB 部署指南

本文说明 HMDB 代谢物 XML 接口在服务器上的上线、更新和排障。接口用法见 [HMDB 接口指南](参考库-HMDB接口指南.md)，KEGG 见 [KEGG 部署指南](参考库-KEGG部署指南.md)。

## 1. 工作方式

```
服务器 data/refdb/hmdb-<版本>/                部署时 migrate 容器             app 容器
 ├── hmdb.sqlite（索引）  ───── 导入 ─────>  参考库 kawaru_refdb  <── 查索引 ──┐
 └── metabolites/…/*.xml  <──────────────────────── 按索引读文件 ───────────────┘
```

- 索引（accession → XML 路径，共 217,920 条）导入独立的参考库 `kawaru_refdb`。它和业务库在同一个 MariaDB 里，只是库名不同。XML 不入库，接口直接从磁盘读。
- 每次部署时，`migrate` 容器先升级业务库，再运行 `python -m tools.refdb_sync`：
  - 自动建库建表，把 `data/refdb/` 下最新的 `hmdb-<版本>/` 导入，再一次性原子切换。
  - 库里的版本号和表结构都没变就直接跳过。
  - 同步失败只打印提示，不阻塞部署，参考库保持原样。
- 参考库不归 Alembic 管，也不在 CD 的数据库备份范围里，随时可以从磁盘上的数据重建。

## 2. 上传文件

服务器单次上传上限为 1200 MB。`metabolites/` 下的分片分成两个独立的 ZIP，分别上传。ZIP 内从 `000/` 这样的分片目录开始。索引文件 `hmdb.sqlite` 单独上传。

| 上传文件名 | 内容 | 大小 |
| --- | --- | --- |
| `归档1.zip` | `000` 至 `095` 范围内的分片 | 约 606 MB |
| `归档2.zip` | `096` 至 `304` 范围内的分片 | 约 772 MB |

使用现有的 macOS 压缩包时，将 `归档.zip` 和 `归档 2.zip` 分别以 `归档1.zip` 和 `归档2.zip` 上传。两包解压后共有 217,920 个 XML，约 6.5 GB。

## 3. 首次上线（dev、prod 各做一次）

**1. 上传并解压。** 在服务器上创建正式目录。目录名里的版本号须与 `hmdb.sqlite` 中的 `meta.version` 一致。

```bash
export ENV_NAME=dev   # 或 prod
HMDB_DIR="/opt/kawaru-${ENV_NAME}/data/refdb/hmdb-2021-10-24"
mkdir -p "$HMDB_DIR/metabolites"
```

将两个 ZIP 分别上传到 `hmdb-2021-10-24/`，再解压到该目录下的 `metabolites/`。

```bash
cd "$HMDB_DIR" &&
  unzip -oq '归档1.zip' -x '__MACOSX/*' -d metabolites &&
  unzip -oq '归档2.zip' -x '__MACOSX/*' -d metabolites
```

两包都解压成功后，再把 `hmdb.sqlite` 上传到 `hmdb-2021-10-24/`，并执行 `chmod -R a+rX "$HMDB_DIR"` 让容器能读取。导入器以 `hmdb.sqlite` 识别版本目录。解压后的文件位置如下。

```text
hmdb-2021-10-24/
├── hmdb.sqlite
└── metabolites/
    ├── 000/HMDB0000001.xml
    └── 096/HMDB0096000.xml
```

**2. 导入。**

- 服务器还没部署过含参考库功能的代码：下次 push `dev` / `main` 时，CD 会自动导入。
- 已经部署过：可以立即手动同步一次，不必等下次部署。先按 [部署指南](部署指南.md) 第 5 节 `export APP_IMAGE`，然后：

```bash
cd /opt/kawaru-${ENV_NAME}
docker compose -f docker-compose.${ENV_NAME}.yml -p kawaru-${ENV_NAME} run --rm migrate \
  python -m tools.refdb_sync --dataset hmdb
```

**3. 确认。**

- 输出里出现 `✅ [hmdb] 导入完成：版本 2021-10-24，共 217920 行，已原子切换`。自动导入时看 CD 日志的 migrate 步骤，手动同步时看命令输出。
- 用登录 token 请求一次接口，能返回 XML 即可：

```bash
curl -s -H "Authorization: Bearer <token>" https://<API 域名>/hmdb/metabolites/HMDB0000001/xml | head -c 200
```

首次导入要逐个确认 21.8 万个 XML 都在磁盘上，再写库，大约需要一两分钟。之后版本没变的部署会直接跳过。

## 4. 配置

不需要改配置。配置里的 `refdb` 段全部有默认值：库名 `kawaru_refdb`，数据目录 `/app/data/refdb`。确实要改时，在 `${ENV_NAME}-config.yaml` 里写，写法见 [config_example.yaml](../../config_example.yaml) 末尾。

compose 已把宿主机的 `./data/refdb` 只读挂载给 `app` 和 `migrate`，不需要另外操作。

> 如果之前在服务器配置里加过 `storage.hmdb_xml_root`，一定要删掉。配置不允许出现未知项，留着会导致启动失败。

## 5. 更新版本、回退、重导

- **更新版本**：按第 3 节将数据上传到 `hmdb-<新版本>/`。下次部署或手动同步时会自动切到新版本。确认无误后可以删掉旧目录。
- **回退**：把新版本目录改名，加上 `_` 前缀（如 `_hmdb-2025-06-01`），再手动同步一次，就会切回剩下目录里版本最新的那个。前提是旧目录还在。
- **重导同一版本**（比如修了数据但版本号没变）：同步发现版本相同会跳过，需要强制导入：

```bash
docker compose -f docker-compose.${ENV_NAME}.yml -p kawaru-${ENV_NAME} run --rm migrate \
  python -m tools.refdb_sync --dataset hmdb --dir /app/data/refdb/hmdb-2021-10-24 --yes
```

## 6. 常用命令

以下命令在 `/opt/kawaru-${ENV_NAME}` 下执行，事先需要 `export APP_IMAGE`：

```bash
COMPOSE="docker compose -f docker-compose.${ENV_NAME}.yml -p kawaru-${ENV_NAME}"
$COMPOSE run --rm migrate python -m tools.refdb_sync --dataset hmdb --dry-run   # 只看会做什么，不写库
$COMPOSE run --rm migrate python -m tools.refdb_sync --dataset hmdb             # 立即同步
$COMPOSE logs migrate                                                            # 最近一次部署时的同步输出
```

在本地校验数据包（不连库，也不需要配置）：

```bash
uv run python -m tools.refdb_sync --dataset hmdb --dir dbexample/hmdb-2021-10-24 --dry-run --skip-file-check
```

## 7. 故障排查

| 现象 | 原因 | 处理 |
|---|---|---|
| 接口返回 503 `HMDB index is not loaded` | 还没导入，或者同步失败了 | 查看 migrate 输出里 `[hmdb]` 开头的行，修好后手动同步 |
| 接口返回 503 `Reference data root is not configured` | 配置里把 `refdb.data_root` 设成了 null | 删掉这个配置项，用默认值 |
| 接口返回 404 `HMDB XML file missing`，app 日志里有 `hmdb xml missing on disk` | 库里有这条记录，磁盘上没有文件 | 检查 XML 是否拷全，目录名是不是 `hmdb-<版本>` |
| 同步报 `缺少 N 个 XML 文件` | ZIP 未完整解压，或解压位置错误 | 检查两个 ZIP 是否都已解压到正式目录下的 `metabolites/`，补齐后重新同步 |
| 同步报 `目录版本 … 与 meta.version … 不一致` | 目录名写错了 | 改成 `hmdb-<meta.version>` |
| 同步报 `… 下没有可导入的版本目录` | 目录名不符合 `hmdb-<版本>`，还带着 `_` 前缀，或者缺 `hmdb.sqlite` | 检查目录名和文件 |
| 同步报 Permission denied | 容器（uid 1000）读不到文件 | `chmod -R a+rX /opt/kawaru-${ENV_NAME}/data/refdb` |
| 同步报 `另一个参考库导入正在进行` | 手动同步和部署中的 migrate（或另一个手动同步）撞上了；后来的那个直接放弃，库不受影响 | 等正在进行的导入结束，需要时再手动同步一次 |
