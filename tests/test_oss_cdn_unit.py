"""OSS 下载 URL 生成单元测试（无需 OSS / DB / Redis）

覆盖：
- RAW 下载：CDN 直链不带任何 OSS 签名参数，对象键正确百分号编码。
- zarr 根 URL：未配置 CDN 时返回 503；配置时返回尾带 / 的根 URL。

运行：
    uv run pytest tests/test_oss_cdn_unit.py -v
"""
from __future__ import annotations

import pytest
from fastapi import HTTPException

import storage.oss.oss_storage as oss_storage
from storage.oss.oss_storage import OssStorage


class TestCdnDownloadUrl:
    """CDN 直链：不能携带任何 OSS 签名参数，否则与 CDN 回源的 Authorization 冲突"""

    def test_cdn_url_has_no_oss_signature(self):
        url = OssStorage.prepare_download_url(
            "origin/ab12/34/sample.imzML", "https://cdn.neonexus.top"
        )

        assert url == (
            "https://cdn.neonexus.top/origin/ab12/34/sample.imzML"
            "?response-content-disposition=attachment"
        )
        for param in ("x-oss-signature", "x-oss-credential", "x-oss-date", "x-oss-expires"):
            assert param not in url

    def test_cdn_url_encodes_object_key(self):
        url = OssStorage.prepare_download_url(
            "origin/ab12/34/测试 file+.imzML", "https://cdn.neonexus.top/"
        )

        assert url == (
            "https://cdn.neonexus.top/origin/ab12/34/"
            "%E6%B5%8B%E8%AF%95%20file%2B.imzML"
            "?response-content-disposition=attachment"
        )


class TestZarrPublicUrl:
    """zarr 与 RAW 下载共用 oss_cdn_domain，未配置时统一 503"""

    def test_zarr_url_requires_cdn(self, monkeypatch):
        monkeypatch.setattr(oss_storage, "OSS_CDN_DOMAIN", None)

        with pytest.raises(HTTPException) as exc_info:
            OssStorage.prepare_zarr_public_url("results/ab12/34")

        assert exc_info.value.status_code == 503

    def test_zarr_url_returns_root_with_trailing_slash(self, monkeypatch):
        monkeypatch.setattr(oss_storage, "OSS_CDN_DOMAIN", "https://cdn.neonexus.top/")

        url = OssStorage.prepare_zarr_public_url("/results/ab12/34/")

        assert url == "https://cdn.neonexus.top/results/ab12/34/"