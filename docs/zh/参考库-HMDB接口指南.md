# HMDB 接口指南

面向前端。HMDB 只有一个接口：按 accession 取代谢物的 XML 原文。部署相关见 [HMDB 部署指南](参考库-HMDB部署指南.md)。

## 1. 接口一览

| 方法 | 路径 | 返回 |
|---|---|---|
| GET | `/hmdb/metabolites/{accession}/xml` | 该代谢物的 XML 原文（`application/xml`） |

- **需要登录**：请求头带 `Authorization: Bearer <token>`，和其它接口用同一个登录 token。
- **数据**：HMDB 2021-10-24 快照，XML 内的 `<version>` 字段为 5.0，共 217,920 个代谢物。
- **返回格式**：成功时返回 XML，不是 JSON；失败时返回 JSON 错误，见第 5 节。

## 2. 请求参数

| 参数 | 位置 | 说明 |
|---|---|---|
| `accession` | 路径 | `HMDB` 加 7 位数字，如 `HMDB0000001`。不区分大小写；也接受 HMDB 4.0 之前的 5 位旧号，`HMDB00001` 等同于 `HMDB0000001` |

只能用主 accession 查询。XML 里 `<secondary_accessions>` 列出的次要编号查不到。

```
GET /hmdb/metabolites/HMDB0000001/xml
Authorization: Bearer <token>
```

## 3. 响应

成功返回 `200`，响应头如下：

| 响应头 | 值 |
|---|---|
| `Content-Type` | `application/xml` |
| `Cache-Control` | `private, max-age=86400`：浏览器缓存 1 天 |
| `ETag`、`Last-Modified` | 有。缓存过期后浏览器会自动带上它们做条件请求 |
| `Content-Disposition` | `inline; filename="HMDB0000001.xml"` |

文件大小：中位数约 35 KB，99% 在 70 KB 以内；个别很大，最大约 9 MB（`HMDB0002111`，水）。

XML 结构示意（字段值以实际文件为准）：

```xml
<?xml version="1.0" encoding="UTF-8"?>
<hmdb xmlns="http://www.hmdb.ca">
  <metabolite>
    <version>5.0</version>
    <accession>HMDB0000001</accession>
    <secondary_accessions>…</secondary_accessions>
    <name>…</name>
    <synonyms>…</synonyms>
    <chemical_formula>…</chemical_formula>
    <average_molecular_weight>…</average_molecular_weight>
    <monisotopic_molecular_weight>…</monisotopic_molecular_weight>
    …
    <kegg_id>…</kegg_id>
    …
  </metabolite>
</hmdb>
```

常用字段，都是 `<metabolite>` 的直接子节点：

| 字段 | 含义 |
|---|---|
| `accession` | 主 accession |
| `name` / `synonyms` | 名称 / 同义名列表 |
| `chemical_formula` | 分子式 |
| `average_molecular_weight` | 平均分子量 |
| `monisotopic_molecular_weight` | 单同位素质量。拼写是 HMDB 原样的 monisotopic，不是 monoisotopic |
| `iupac_name`、`smiles`、`inchi`、`inchikey` | 结构标识 |
| `description` | 描述 |
| `taxonomy`、`biological_properties` | 分类、生物学属性（嵌套结构） |
| `kegg_id`、`pubchem_compound_id`、`chebi_id` | 外部数据库 ID |

解析时要注意两点：
- 所有元素都在命名空间 `http://www.hmdb.ca` 下，按标签名取元素要带命名空间。
- `name` 这类标签在嵌套结构里也会出现，取字段时只看 `<metabolite>` 的直接子节点，否则可能取错。

## 4. 前端调用示例

```ts
const HMDB_NS = "http://www.hmdb.ca";

/** 统一取错误信息：detail 可能是列表，也可能是字符串（部分 401） */
function errorMessage(body: any, status: number): string {
  const detail = body?.detail;
  return (Array.isArray(detail) ? detail[0]?.msg : detail) ?? `HTTP ${status}`;
}

export async function fetchHmdbMetabolite(accession: string, token: string) {
  const res = await fetch(`${API_BASE}/hmdb/metabolites/${encodeURIComponent(accession)}/xml`, {
    headers: { Authorization: `Bearer ${token}` },
  });
  if (!res.ok) {
    throw new Error(errorMessage(await res.json().catch(() => null), res.status));
  }

  const doc = new DOMParser().parseFromString(await res.text(), "application/xml");
  const metabolite = doc.getElementsByTagNameNS(HMDB_NS, "metabolite")[0];
  // 只取 <metabolite> 的直接子节点
  const field = (tag: string) =>
    Array.from(metabolite.children).find((el) => el.localName === tag)?.textContent?.trim() ?? "";

  return {
    accession: field("accession"),
    name: field("name"),
    formula: field("chemical_formula"),
    monoisotopicMass: Number(field("monisotopic_molecular_weight")) || null,
    keggId: field("kegg_id") || null,
    raw: doc, // 需要更多字段时直接用 XML 文档
  };
}
```

## 5. 错误

错误时返回 JSON，信息在 `detail` 里。大多数是列表，取 `detail[0].msg`：

```json
{"detail": [{"type": "", "loc": [], "msg": "HMDB metabolite not found", "input": {}, "ctx": {}}]}
```

| 状态码 | 含义 | `msg` |
|---|---|---|
| 401 | 没登录、token 失效或已登出 | `Not authenticated`、`Invalid token`、`Token expired` 等（部分 401 的 `detail` 是字符串） |
| 404 | 没有这个代谢物 | `HMDB metabolite not found` |
| 404 | 有这条记录，但服务器上缺文件（数据没部署完整） | `HMDB XML file missing` |
| 422 | accession 格式不对 | `String should match pattern '^[Hh][Mm][Dd][Bb]([0-9]{5}\|[0-9]{7})$'` |
| 503 | 服务器还没导入 HMDB 数据，或没配置数据目录 | `HMDB index is not loaded`、`Reference data root is not configured` |

建议前端把 404 提示为"未找到该代谢物"，把 503 提示为"HMDB 数据暂不可用"。

## 6. 其它说明

- **缓存**：浏览器按 `Cache-Control` 缓存 1 天，同一个 accession 重复打开不会重复下载。数据换版本后，最迟一天内拿到新内容。
- **跳到 KEGG**：XML 里的 `<kegg_id>`（如 `C00031`）可以直接查 KEGG 接口 `GET /kegg/get/C00031`，见 [KEGG 接口指南](参考库-KEGG接口指南.md)。
- **SI 注释库**：`/annotations/si-db/*` 是另一个独立的接口（数据来源为 hmdb_4.csv），和这里互不影响。
