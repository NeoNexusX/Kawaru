# KEGG 接口指南

面向前端。接口的路径写法和检索语义对照 [KEGG 官方 REST API](https://www.kegg.jp/kegg/rest/keggapi.html)，返回改成 JSON。部署相关见 [KEGG 部署指南](参考库-KEGG部署指南.md)。

## 1. 接口一览

| 操作 | 方法与路径 | 用途 |
|---|---|---|
| info | `GET /kegg/info/{database}` | 数据版本与条目数 |
| list | `GET /kegg/list/{database}` | 一个库的全部 ID 和名称 |
| list | `GET /kegg/list/{条目}` | 指定条目的名称（最多 10 个） |
| find | `GET /kegg/find/{database}/{关键词}` | 关键词检索 |
| find | `GET /kegg/find/compound/{值}/{选项}` | 化合物按分子式 / 质量检索；选项为 `formula`、`exact_mass`、`mol_weight`、`nop` |
| get | `GET /kegg/get/{条目}` | 条目详情与关联数据（最多 10 个） |
| get | `GET /kegg/get/{通路}/image` | 通路图 PNG |
| get | `GET /kegg/get/{BRITE}/json` | 整棵 BRITE 树 |
| link | `GET /kegg/link/{目标库}/{源库或条目}` | 条目之间的关联 |

- **需要登录**：请求头带 `Authorization: Bearer <token>`，和其它接口用同一个登录 token。
- **数据范围**：KEGG 2026-11-18 快照，包括化合物 19,692、反应 12,560、参考通路 588（都有通路图）、BRITE 层级 46 棵。只有这四类，药物、酶、基因、疾病等不在库里。
- **返回格式**：除通路图（PNG）外都返回 JSON。

## 2. 通用约定

### 2.1 库名与条目 ID

| 库 | 库名（缩写） | 条目 ID | 例子 |
|---|---|---|---|
| 化合物 | `compound`（`cpd`） | C 加 5 位数字 | `C00031` |
| 反应 | `reaction`（`rn`） | R 加 5 位数字 | `R00200` |
| 参考通路 | `pathway`（`path`） | map 加 5 位数字 | `map00010` |
| BRITE 层级 | `brite`（`br`） | br 加 5 位数字 | `br08001` |

- ID 不区分大小写，也可以带官方前缀，如 `cpd:C00031`、`path:map00010`。返回值统一是不带前缀的官方写法，如 `C00031`、`map00010`。
- 多个条目用 `+` 连接，可以混合不同的库，如 `C00031+R00200`。重复的条目会自动去重。

### 2.2 拼 URL 的注意事项

- 关键词中的空格、引号等特殊字符要编码；多个关键词之间用字面的 `+` 连接：`keywords.map(encodeURIComponent).join("+")`。
- 关键词本身包含 `+` 时，用双引号把它整体括起来再编码，如 `encodeURIComponent('"a+b"')`。服务器会把编码过的 `%2B` 解回 `+`，不括起来就会被当作关键词分隔。
- 关键词里不能出现 `/`，会被当成路径分隔符。

### 2.3 错误

错误时返回 JSON，信息在 `detail` 里。多数是列表，取 `detail[0].msg`；部分 401 的 `detail` 是字符串，需要兼容：

```ts
function errorMessage(body: any, status: number): string {
  const detail = body?.detail;
  return (Array.isArray(detail) ? detail[0]?.msg : detail) ?? `HTTP ${status}`;
}
```

| 状态码 | 含义 | `msg` 示例 |
|---|---|---|
| 400 | 请求写法不对：库名不认识、ID 格式不对、选项不支持、条目数超过上限 | `unsupported database 'drug' (…)`、`too many entries: at most 10 per request`、`option 'mol' is not available in this database (available: image, json)` |
| 401 | 没登录、token 失效或已登出 | `Not authenticated`、`Invalid token` |
| 404 | `get` 请求的条目一个都不存在；通路图文件缺失 | `KEGG entries not found`、`KEGG pathway image missing` |
| 503 | 服务器还没导入 KEGG 数据 | `KEGG database is not loaded` |

### 2.4 缓存

- 数据按版本整体更新，`info` 返回的 `version` 可以作为前端缓存的键。比如 `list/compound`（约 1 MB）可以一直缓存到版本变化。
- 通路图和 BRITE 树带 `Cache-Control: private, max-age=86400`（浏览器缓存 1 天），通路图还有 `ETag`。

### 2.5 和官方 KEGG API 的差异

- 返回 JSON，不是官方的纯文本；字段名见下文。
- `find` 的分子式检索中，与查询完全相同的结果排在最前面。
- `link` 的条目数上限为 1000，官方没有规定上限。
- 官方的 `conv`、`ddi` 不提供。`get` 只支持 `image`（通路图）和 `json`（BRITE 树）两个选项。

## 3. info：版本与条目数

`GET /kegg/info/kegg` 返回整体信息：

```json
{
  "database": "kegg",
  "version": "2026-11-18",
  "built_at": "2026-11-30T07:53:27",
  "imported_at": "2026-12-01T02:10:45",
  "entries": {
    "compound": 19692, "reaction": 12560, "pathway": 588, "pathway_image": 588,
    "brite": 46, "brite_node": 275107,
    "compound_pathway": 20001, "compound_reaction": 52837, "reaction_pathway": 20034, "compound_brite": 9679
  },
  "upstream_release": "kegg\tKEGG (Kyoto Encyclopedia of Genes and Genomes)\n\tpathway        588  2026/11/16\n…"
}
```

`GET /kegg/info/compound` 只返回该库的条目数，以及 KEGG 官方 release 里对应的那一行：

```json
{
  "database": "compound",
  "version": "2026-11-18",
  "built_at": "2026-11-30T07:53:27",
  "imported_at": "2026-12-01T02:10:45",
  "entries": {"compound": 19692},
  "upstream_release": "compound    19,692  2026/11/16"
}
```

- `version` 是数据快照日期。
- `built_at`、`imported_at` 是 UTC 时间，不带时区；上面的 `imported_at` 只是示意。
- `{database}` 可以是 `kegg`、四个库名或它们的缩写。

## 4. list：ID 与名称

`GET /kegg/list/pathway` 返回一个库的全部条目，按 ID 排序：

```json
{
  "entries": [
    {"id": "map00010", "name": "Glycolysis / Gluconeogenesis"},
    {"id": "map00020", "name": "Citrate cycle (TCA cycle)"}
  ],
  "missing": []
}
```

`GET /kegg/list/C00031+R00200+C99999` 返回指定条目，最多 10 个；库里没有的列在 `missing`：

```json
{
  "entries": [
    {"id": "C00031", "name": "D-Glucose"},
    {"id": "R00200", "name": "ATP:pyruvate 2-O-phosphotransferase"}
  ],
  "missing": ["C99999"]
}
```

- `name` 是第一个名称。全部名称要用 `get` 取。
- 全量列表的条数：compound 19,692，reaction 12,560，pathway 588，brite 46。少数反应和 BRITE 的名称为空串。

## 5. find：检索

`find` 没有分页，会返回所有命中结果，和官方一致。像 `a` 这样的短关键词可能命中上千条，建议前端限制最少输入 2～3 个字符，结果列表用虚拟滚动。

结果按 ID 排序。化合物结果额外带 `formula`、`exact_mass`、`mol_weight`；值为空的字段不返回。其它库的结果只有 `id` 和 `name`。

### 5.1 关键词

`GET /kegg/find/{database}/{关键词}`，不区分大小写，按子串匹配。

| 库 | 在哪些字段里匹配 |
|---|---|
| compound | ID、全部名称 |
| reaction | ID、名称、定义（如 `ATP + Pyruvate <=> …`） |
| pathway | ID、名称 |
| brite | ID、名称、标题 |

- 多个关键词用 `+` 连接，必须同时满足：`/kegg/find/compound/glucose+phosphate` 命中 13 条。
- 双引号括起来的部分视为一个整体：`/kegg/find/compound/%22D-Glucose%206-phosphate%22` 命中 5 条，第一条是 `C00092`。
- `/kegg/find/pathway/glycolysis` 返回：

```json
{"entries": [{"id": "map00010", "name": "Glycolysis / Gluconeogenesis"}]}
```

### 5.2 分子式：`formula`（仅化合物）

`GET /kegg/find/compound/C6H12O6/formula`，共 50 条：

```json
{
  "entries": [
    {"id": "C00031", "name": "D-Glucose", "formula": "C6H12O6", "exact_mass": 180.0634, "mol_weight": 180.16},
    {"id": "C00095", "name": "D-Fructose", "formula": "C6H12O6", "exact_mass": 180.0634, "mol_weight": 180.16}
  ]
}
```

- 匹配规则沿用官方：元素顺序无关、部分匹配。查询里出现的每个元素，在分子式里的个数都必须一致；其它元素不限。
  - 例如 `O5C7` 能命中 `C7H10O5`、`C7H11NO5`，但不会命中 `C17H10O5`。
  - 分子式按 `.` 和括号拆成几个组分（盐、水合物的各部分，聚合物的重复单元），查询要在**某一个组分**里全部满足，不跨组分累加：`C2H2NOR` 能命中 `C2H4NO2R(C2H2NOR)n`；`C6H12O6` 不会命中 `H2O(C6H10O5)n`。这与官方接口的实测结果一致。
- 与查询完全相同的分子式排在最前面，然后按 ID 排序。
- 查询只能由"元素符号 + 个数"组成，元素符号区分大小写（`Co` 是钴）。写错时返回 400。

### 5.3 质量：`exact_mass` / `mol_weight`（仅化合物）

- `exact_mass` 是单同位素质量，`mol_weight` 是分子量。库里保留 4 位小数，没有质量的化合物不会被检索到。
- 单个值按查询的小数位四舍五入匹配，规则同官方：`/kegg/find/compound/180.06/exact_mass` 匹配 180.055 ≤ x < 180.065，共 52 条，包括 `C00031`。
- `a-b` 表示闭区间：`/kegg/find/compound/300-301/mol_weight` 匹配 300 ≤ x ≤ 301。

按 ppm 容差查（例如质谱 m/z 注释）时，接口本身没有 ppm 参数，由前端算好区间再查。m/z 换算成中性质量（扣除加合离子）也由前端完成：

```ts
function massRange(mass: number, ppm: number): string {
  const tol = (mass * ppm) / 1e6;
  return `${(mass - tol).toFixed(4)}-${(mass + tol).toFixed(4)}`;
}
// 180.0634，5 ppm → /kegg/find/compound/180.0625-180.0643/exact_mass
```

### 5.4 原样匹配：`nop`（仅化合物）

`/kegg/find/compound/{关键词}/nop` 不对关键词做 `+` 切分和引号处理，整串当作一个关键词匹配。

## 6. get：条目详情

`GET /kegg/get/{条目}`：
- 一次最多 10 个条目，可以混合不同的库，返回顺序与请求一致。
- 库里没有的条目列在 `missing`；一个都没有时返回 404。
- `entries` 里每项的 `database` 字段标明类型，前端按它区分渲染。

### 6.1 化合物

`GET /kegg/get/C00031`：

```jsonc
{
  "entries": [{
    "database": "compound",
    "id": "C00031",
    "name": "D-Glucose",
    "names": ["D-Glucose", "Grape sugar", "Dextrose", "Glucose", "D-Glucopyranose"],
    "formula": "C6H12O6",
    "exact_mass": 180.0634,
    "mol_weight": 180.16,
    "comment": "alpha-D-Glucose [CPD:C00267] beta-D-Glucose [CPD:C00221]",
    "pathways": [
      {"id": "map00010", "name": "Glycolysis / Gluconeogenesis"},
      {"id": "map00030", "name": "Pentose phosphate pathway"}
    ],                                                           // 共 35 条
    "reactions": ["R00010", "R00015", "R00028"],                 // 共 136 条，只有 ID
    "brite": [
      {"id": "br08001", "name": "Biochemical compound",
       "path": ["Carbohydrates", "Monosaccharides", "Aldoses [Fig]", "D-Glucose"]}
    ]
  }],
  "missing": []
}
```

| 字段 | 说明 |
|---|---|
| `name` / `names` | 第一个名称 / 全部名称 |
| `formula` | 分子式；没有时为空串（共 653 个，如 `C00028` Acceptor） |
| `exact_mass`、`mol_weight` | 可能为 `null`（共 2,470 个，如聚合物 `C00012` Peptide，分子式为 `C2H4NO2R(C2H2NOR)n`） |
| `comment` | 备注，多数为空串 |
| `pathways` | 所在通路（ID 与名称），最多一百多条 |
| `reactions` | 参与的反应 ID。有的化合物很多，水 `C00001` 有 4,412 个；需要名称时用 `list` 分批取 |
| `brite` | 所在的 BRITE 层级，`path` 是从根到叶子的节点名称 |

### 6.2 反应

`GET /kegg/get/R00200`：

```jsonc
{
  "database": "reaction",
  "id": "R00200",
  "name": "ATP:pyruvate 2-O-phosphotransferase",
  "names": ["ATP:pyruvate 2-O-phosphotransferase"],
  "definition": "ATP + Pyruvate <=> ADP + Phosphoenolpyruvate",
  "equation": "C00002 + C00022 <=> C00008 + C00074",
  "remark": "",
  "comment": "",
  "compounds": [
    {"id": "C00002", "name": "ATP"}, {"id": "C00008", "name": "ADP"},
    {"id": "C00022", "name": "Pyruvate"}, {"id": "C00074", "name": "Phosphoenolpyruvate"}
  ],
  "pathways": [
    {"id": "map00010", "name": "Glycolysis / Gluconeogenesis"},
    {"id": "map00620", "name": "Pyruvate metabolism"}
  ]                                                              // 共 7 条
}
```

- `equation` 用化合物 ID 书写，可以把其中的 ID 渲染成链接。
- 约 3,250 个反应的 `name` 为空串，界面上可以改为显示 `definition`。

### 6.3 通路

`GET /kegg/get/map00010`：

```jsonc
{
  "database": "pathway",
  "id": "map00010",
  "name": "Glycolysis / Gluconeogenesis",
  "class": "Metabolism; Carbohydrate metabolism",
  "description": "Glycolysis is the process of converting glucose into pyruvate and …",
  "image": {"url": "/kegg/get/map00010/image", "width": 720, "height": 1029, "bytes": 82144},
  "compounds": [
    {"id": "C00022", "name": "Pyruvate"}, {"id": "C00024", "name": "Acetyl-CoA"}
  ],                                                             // 共 31 条
  "reactions": ["R00014", "R00199", "R00200"]                    // 共 56 条，只有 ID
}
```

- `class`、`description` 可能为空串。比如总图 `map01100` 的 `class` 为空。
- 总图很大：`map01100` 有 3,359 个化合物、4,894 个反应，图片 4961×3199、约 2.3 MB。
- `image.url` 是相对于 API 根地址的路径，取图方法见 6.5。

### 6.4 BRITE 层级

`GET /kegg/get/br08001` 只返回概要信息：

```json
{"database": "brite", "id": "br08001", "name": "Biochemical compound", "title": "Biochemical compound", "category": "D", "node_count": 847}
```

整棵树用 6.6 的 `json` 选项取。

### 6.5 通路图：`image`

`GET /kegg/get/map00010/image` 返回 PNG，一次只能取一个通路。

接口要求 `Authorization` 头，所以不能直接写成 `<img src="…">`（浏览器不会带上 token，会返回 401）。需要先用 `fetch` 取回，再转成 object URL：

```ts
async function loadPathwayImage(mapId: string, token: string): Promise<string> {
  const res = await fetch(`${API_BASE}/kegg/get/${mapId}/image`, {
    headers: { Authorization: `Bearer ${token}` },
  });
  if (!res.ok) throw new Error(errorMessage(await res.json().catch(() => null), res.status));
  return URL.createObjectURL(await res.blob()); // 给 <img src>；不用时调用 URL.revokeObjectURL 释放
}
```

### 6.6 BRITE 树：`json`

`GET /kegg/get/br08001/json` 返回一整棵树，一次只能取一个 BRITE：

```jsonc
{
  "name": "br08001",
  "title": "Biochemical compound",
  "children": [
    {"name": "Organic acids", "children": [
      {"name": "Carboxylic acids [Fig]", "children": [
        {"name": "Monocarboxylic acids", "children": [
          {"name": "Formate; Methanoate", "entry_id": "C00058", "entry_type": "compound"},
          {"name": "Acetate; Ethanoate", "entry_id": "C00033", "entry_type": "compound"}
        ]}
      ]}
    ]},
    {"name": "Lipids", "children": [ … ]}
  ]
}
```

- 结构和官方 JSON 一致：每个节点有 `name`，有子节点时带 `children`。叶子节点如果对应某个条目，会带 `entry_id` 和 `entry_type`。
- `entry_type` 可能是 `compound`、`reaction`、`drug`、`enzyme`、`disease`、`glycan`。只有 `compound` 和 `reaction` 能用本接口查详情；其它类型可以链接到 KEGG 官网 `https://www.kegg.jp/entry/<entry_id>`。
- 有的树很大，最大的 `br08620` 有 3.1 万个节点、深 14 层，JSON 有几 MB。建议展示时用懒渲染或虚拟滚动的树组件，并按 `version` 缓存。

## 7. link：关联

`GET /kegg/link/{目标库}/{源}`，源可以是：
- **库名**：返回整库的关联对，如 `/kegg/link/pathway/compound` 返回 20,001 对。
- **条目**：用 `+` 连接，最多 1000 个，可以混合不同的库，如 `/kegg/link/pathway/C00031+C00022`。

支持的组合，正反两个方向都可以查：

| 源 ↔ 目标 | 说明 |
|---|---|
| compound ↔ pathway | 化合物所在的通路 |
| compound ↔ reaction | 化合物参与的反应 |
| reaction ↔ pathway | 反应所在的通路 |
| compound ↔ brite | 化合物所在的 BRITE 层级（经叶子节点归到层级，已去重） |

`GET /kegg/link/pathway/C00031` 共 35 对：

```json
{"links": [{"source": "C00031", "target": "map00010"}, {"source": "C00031", "target": "map00030"}]}
```

- 结果按 `source`、`target` 排序，只有 ID，需要名称时用 `list` 补。
- 同一个库自己关联自己，或者表里没有的组合（如 `pathway ↔ brite`），返回 400。

## 8. 常见用法

| 场景 | 调用顺序 |
|---|---|
| m/z 注释候选 | 算出中性质量的区间 → `find/compound/{a-b}/exact_mass` → 对感兴趣的候选 `get`（每次最多 10 个） |
| 化合物详情页 | `get/C…`：通路、反应、BRITE 路径一次拿全；反应名称用 `list/R…+R…` 分批补 |
| 通路页 | `get/map…` 拿化合物和反应，`get/map…/image` 拿图 |
| BRITE 浏览 | `list/brite` 列出全部层级 → `get/br…/json` 取整棵树 |
| 从 HMDB 跳到 KEGG | HMDB XML 里的 `<kegg_id>` → `get/{kegg_id}`，见 [HMDB 接口指南](参考库-HMDB接口指南.md) |
