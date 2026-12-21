"""公开 HTTP 行情客户端: 新浪分钟 K 线 + 腾讯五档快照."""
from __future__ import annotations

import json
import re
from typing import Any

import httpx

_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
_SINA_JSONP = re.compile(r"=\((\[.*\])\)\s*;?\s*$", re.S)
_TENCENT_LINE = re.compile(r'v_([a-z]{2}\d{6})="([^"]*)"')


class UpstreamError(RuntimeError):
    """上游接口明确失败 (网络/协议/限频); 调用方须显式上报, 不转成空数据。"""


class SinaClient:
    KLINE_URL = (
        "https://quotes.sina.cn/cn/api/jsonp_v2.php/var%20_data=/"
        "CN_MarketDataService.getKLineData"
    )

    def __init__(self, timeout: float = 12.0) -> None:
        self._client = httpx.Client(
            timeout=timeout,
            follow_redirects=True,
            headers={"User-Agent": _UA, "Referer": "https://finance.sina.com.cn"},
        )

    def kline(self, code: str, scale: int = 1, datalen: int = 1023) -> list[dict[str, Any]]:
        try:
            resp = self._client.get(
                self.KLINE_URL,
                params={"symbol": code, "scale": int(scale), "ma": "no", "datalen": int(datalen)},
            )
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            raise UpstreamError(f"新浪 K 线请求失败: {exc}") from exc
        text = resp.text
        match = _SINA_JSONP.search(text.strip())
        if not match:
            if "location.href" in text or "<html" in text.lower():
                return []
            raise UpstreamError("新浪 K 线响应格式无法解析")
        try:
            rows = json.loads(match.group(1))
        except json.JSONDecodeError as exc:
            raise UpstreamError("新浪 K 线响应 JSON 解析失败") from exc
        return [r for r in rows if isinstance(r, dict) and r.get("day")]

    def close(self) -> None:
        self._client.close()


class TencentClient:
    QUOTE_URL = "https://qt.gtimg.cn/q="

    def __init__(self, timeout: float = 10.0) -> None:
        self._client = httpx.Client(
            timeout=timeout,
            follow_redirects=True,
            headers={"User-Agent": _UA, "Referer": "https://gu.qq.com/"},
        )

    def quotes(self, codes: list[str]) -> dict[str, dict[str, Any]]:
        if not codes:
            return {}
        try:
            resp = self._client.get(self.QUOTE_URL + ",".join(codes))
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            raise UpstreamError(f"腾讯快照请求失败: {exc}") from exc
        text = resp.content.decode("gbk", errors="replace")
        out: dict[str, dict[str, Any]] = {}
        for code, payload in _TENCENT_LINE.findall(text):
            f = payload.split("~")
            if len(f) < 40:
                continue
            out[code] = {
                "name": f[1], "last": f[3], "prev_close": f[4], "open": f[5],
                "volume": f[6],
                "bid": [[f[9 + 2 * i], f[10 + 2 * i]] for i in range(5)],
                "ask": [[f[19 + 2 * i], f[20 + 2 * i]] for i in range(5)],
                "time": f[30], "change": f[31], "pct": f[32], "high": f[33], "low": f[34],
                "amount": f[35].split("/")[2] if "/" in f[35] else None,
            }
        return out

    def close(self) -> None:
        self._client.close()
