"""免费兜底数据源 provider: 分钟K / 全量分钟 / 五档盘口 (v1.2.0).

优化要点:
  - 按 [start, max(end, today)] 和 scale 动态计算 datalen (单日 1m: 1023 -> 256, 60m -> 20)
  - 盘后空窗口 / 非法区间 / 重复标的提前跳过与去重, 且空任务不调 on_chunk_done(0, 0)
  - iter_minute 改为单日 flush + 大帧 (1000 只 / 25 万行), 避免跨 5 日混帧反复重写分区
  - 复用单个 ThreadPoolExecutor + 瞬时失败退避重试一次
"""
from __future__ import annotations

import logging
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime, time as dtime
from typing import Any, Iterator
from zoneinfo import ZoneInfo

import polars as pl

from .client import SinaClient, TencentClient, UpstreamError

logger = logging.getLogger(__name__)

_DATASETS = ("minute", "depth5", "full_minute")
_TZ = ZoneInfo("Asia/Shanghai")
_FREQ_SCALE = {"1m": 1, "1min": 1, "5m": 5, "5min": 5, "15m": 15, "15min": 15, "30m": 30, "30min": 30, "60m": 60, "60min": 60}
_MAX_WORKERS = 6
_DEPTH_BATCH = 60
_MINUTE_CHUNK = 200
_OUTPUT_SYMBOLS = 1000
_OUTPUT_ROWS = 250_000
_MAX_DATALEN = 1023
_RETRY_BACKOFF_S = 0.2
_SESSION_CLOSE = dtime(15, 5)

_MINUTE_SCHEMA = {
    "symbol": pl.Utf8, "datetime": pl.Datetime("us"),
    "open": pl.Float64, "high": pl.Float64, "low": pl.Float64, "close": pl.Float64,
    "volume": pl.Float64, "amount": pl.Float64,
}


@dataclass
class _CnfreeConfig:
    name: str = "cnfree"
    display_name: str = "免费兜底 (新浪+腾讯)"
    datasets: dict = field(default_factory=lambda: dict.fromkeys(_DATASETS))
    path: None = None
    builtin: bool = True


def availability() -> tuple[bool, str]:
    try:
        import httpx  # noqa: F401
    except Exception as exc:  # noqa: BLE001
        return False, f"缺少依赖 httpx: {exc}"
    return True, "ok"


def _to_code(symbol: str) -> str | None:
    if not symbol:
        return None
    s = symbol.strip().upper()
    code, _, suffix = s.partition(".")
    if not code.isdigit():
        return None
    if suffix in ("SH", "SS"):
        return f"sh{code}"
    if suffix == "SZ":
        return f"sz{code}"
    if suffix == "BJ":
        return f"bj{code}"
    if code.startswith(("60", "68", "9")):
        return f"sh{code}"
    if code.startswith(("00", "30", "2")):
        return f"sz{code}"
    if code.startswith(("4", "8")):
        return f"bj{code}"
    return None


def _f(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _now() -> datetime:
    return datetime.now(_TZ).replace(tzinfo=None)


def _wall(dt: datetime | date | None) -> datetime | None:
    if dt is None:
        return None
    if isinstance(dt, datetime):
        return dt.astimezone(_TZ).replace(tzinfo=None) if dt.tzinfo is not None else dt
    return datetime.combine(dt, dtime.min)


def _window_has_bars(start: datetime | None, end: datetime | None, now: datetime) -> bool:
    """判定 [start, end] 是否可能包含已收盘/已产生的分钟线 (剔除盘后空窗与反转区间)。"""
    if start is not None and end is not None and start > end:
        return False
    if start is not None and start > now:
        return False
    if start is not None and start.date() == now.date() and start.time() >= _SESSION_CLOSE:
        return False
    return True


def _minute_datalen(start: datetime | None, end: datetime | None, now: datetime, scale: int) -> int:
    """按 [start, max(end, now)] 估算所需分钟根数 (避免永远拉满 1023)."""
    if start is None:
        return _MAX_DATALEN
    anchor = max(end or now, now)
    bars_per_day = max(4, 240 // scale)
    span_days = max(0, (anchor.date() - start.date()).days) + 1
    trading_est = int(span_days * 0.78) + 1
    return min(_MAX_DATALEN, max(bars_per_day + 16, trading_est * bars_per_day + 16))


def _epoch_ms(stamp: str) -> int | None:
    try:
        return int(datetime.strptime(stamp, "%Y%m%d%H%M%S").replace(tzinfo=_TZ).timestamp() * 1000)
    except (TypeError, ValueError):
        return None


class CnfreeProvider:
    name = "cnfree"
    builtin = True
    minute_history_days = 5

    def __init__(self) -> None:
        self.config = _CnfreeConfig()
        self._sina = SinaClient()
        self._tencent = TencentClient()

    def _symbol_frame(self, symbol: str, code: str, start: datetime | None,
                      end: datetime | None, scale: int, datalen: int) -> pl.DataFrame:
        raw = None
        for attempt in (1, 2):
            try:
                raw = self._sina.kline(code, scale=scale, datalen=datalen)
                break
            except UpstreamError as exc:
                if attempt == 2:
                    logger.warning("cnfree 分钟取数失败 %s: %s", symbol, exc)
                    return pl.DataFrame(schema=_MINUTE_SCHEMA)
                time.sleep(_RETRY_BACKOFF_S)
        rows: list[dict[str, Any]] = []
        for item in raw or ():
            try:
                dt = datetime.strptime(str(item.get("day") or ""), "%Y-%m-%d %H:%M:%S")
            except ValueError:
                continue
            if (start is not None and dt < start) or (end is not None and dt > end):
                continue
            vol = _f(item.get("volume"))
            rows.append({
                "symbol": symbol, "datetime": dt,
                "open": _f(item.get("open")), "high": _f(item.get("high")),
                "low": _f(item.get("low")), "close": _f(item.get("close")),
                "volume": (vol // 100) if vol is not None else None,
                "amount": _f(item.get("amount")),
            })
        return pl.DataFrame(rows, schema=_MINUTE_SCHEMA).sort(["symbol", "datetime"]) if rows else pl.DataFrame(schema=_MINUTE_SCHEMA)

    def iter_minute(self, symbols: list[str], start_time: datetime | date | None = None,
                    end_time: datetime | date | None = None, asset_type: str = "stock",
                    freq: str = "1m", on_chunk_done=None) -> Iterator[pl.DataFrame]:
        if asset_type not in ("stock", "etf"):
            return
        scale = _FREQ_SCALE.get(str(freq).lower())
        if scale is None:
            return
        deduped = list(dict.fromkeys(s for s in (symbols or []) if s))
        if not deduped:
            return
        now = _now()
        start, end = _wall(start_time), _wall(end_time)
        if not _window_has_bars(start, end, now):
            return
        datalen = _minute_datalen(start, end, now, scale)
        valid_pairs = [(sym, code) for sym in deduped if (code := _to_code(sym))]
        if not valid_pairs:
            return
        total = len(valid_pairs)
        done = 0
        # 单日聚合缓冲: 保证每次 yield 只落单个日期分区, 避免跨 5 日混帧放大写入次数
        by_day: dict[date, list[pl.DataFrame]] = {}
        day_rows: dict[date, int] = {}
        day_syms: dict[date, int] = {}

        def _flush(day: date) -> pl.DataFrame:
            parts = by_day.pop(day)
            day_rows.pop(day, None)
            day_syms.pop(day, None)
            return pl.concat(parts, how="vertical_relaxed").sort(["symbol", "datetime"])

        with ThreadPoolExecutor(max_workers=_MAX_WORKERS) as pool:
            for offset in range(0, total, _MINUTE_CHUNK):
                chunk = valid_pairs[offset:offset + _MINUTE_CHUNK]
                frames = list(pool.map(
                    lambda pair: self._symbol_frame(pair[0], pair[1], start, end, scale, datalen),
                    chunk,
                ))
                done += len(chunk)
                if on_chunk_done is not None:
                    on_chunk_done(done, total)
                for frame in frames:
                    if frame.is_empty():
                        continue
                    for day_df in frame.with_columns(pl.col("datetime").dt.date().alias("_d")).partition_by("_d", include_key=False):
                        d = day_df["datetime"][0].date()
                        by_day.setdefault(d, []).append(day_df)
                        day_rows[d] = day_rows.get(d, 0) + day_df.height
                        day_syms[d] = day_syms.get(d, 0) + 1
                for d in sorted(list(by_day)):
                    if day_rows.get(d, 0) >= _OUTPUT_ROWS or day_syms.get(d, 0) >= _OUTPUT_SYMBOLS:
                        yield _flush(d)
        for d in sorted(list(by_day)):
            yield _flush(d)

    def get_minute(self, symbols: list[str], start_time: datetime | date | None = None,
                   end_time: datetime | date | None = None, asset_type: str = "stock",
                   freq: str = "1m", on_chunk_done=None) -> pl.DataFrame:
        chunks = list(self.iter_minute(symbols, start_time, end_time, asset_type, freq, on_chunk_done))
        return pl.concat(chunks, how="vertical_relaxed").sort(["symbol", "datetime"]) if chunks else pl.DataFrame(schema=_MINUTE_SCHEMA)

    def get_intraday_batch(self, symbols: list[str], count: int = 300,
                           asset_type: str = "stock") -> pl.DataFrame:
        if asset_type not in ("stock", "etf"):
            return pl.DataFrame(schema=_MINUTE_SCHEMA)
        today = datetime.now(_TZ).date()
        df = self.get_minute(list(symbols or []), datetime.combine(today, dtime.min),
                             datetime.combine(today, dtime.max), asset_type=asset_type, freq="1m")
        if not df.is_empty() and count and count > 0:
            df = df.group_by("symbol", maintain_order=True).tail(count).sort(["symbol", "datetime"])
        return df

    def get_depth_batch(self, symbols: list[str]) -> dict[str, dict]:
        pairs = list({sym: code for sym in dict.fromkeys(symbols or []) if (code := _to_code(sym))}.items())
        if not pairs:
            return {}
        out: dict[str, dict] = {}
        for i in range(0, len(pairs), _DEPTH_BATCH):
            chunk = pairs[i:i + _DEPTH_BATCH]
            try:
                quotes = self._tencent.quotes([code for _, code in chunk])
            except UpstreamError as exc:
                logger.warning("cnfree 五档取数失败 (第 %d 批): %s", i // _DEPTH_BATCH + 1, exc)
                continue
            for symbol, code in chunk:
                quote = quotes.get(code)
                if not quote:
                    continue
                # 保留空档 (0.00 / 0): 涨停卖五档全 0 / 跌停买五档全 0 是真封板依据
                bids = [(p, _f(v) or 0.0) for raw_p, v in (quote.get("bid") or []) if (p := _f(raw_p)) is not None][:5]
                asks = [(p, _f(v) or 0.0) for raw_p, v in (quote.get("ask") or []) if (p := _f(raw_p)) is not None][:5]
                if not any(p > 0 for p, _ in bids) and not any(p > 0 for p, _ in asks):
                    continue
                out[symbol] = {
                    "bid_prices": [p for p, _ in bids], "bid_volumes": [v for _, v in bids],
                    "ask_prices": [p for p, _ in asks], "ask_volumes": [v for _, v in asks],
                    "timestamp": _epoch_ms(quote.get("time") or ""),
                }
        return out

    def test_dataset(self, dataset: str, symbols: list[str] | None = None) -> dict:
        probe = list(symbols or [])[:5] or ["600519.SH", "000001.SZ", "300750.SZ"]
        try:
            if dataset == "depth5":
                rows = [{"symbol": k, **v} for k, v in self.get_depth_batch(probe).items()]
                return {"provider": self.name, "dataset": dataset, "rows": len(rows),
                        "columns": ["symbol", "bid_prices", "bid_volumes", "ask_prices", "ask_volumes", "timestamp"],
                        "preview": rows[:5]}
            if dataset in ("minute", "full_minute"):
                today = datetime.now(_TZ).date()
                df = self.get_minute(probe, datetime.combine(today, dtime.min), datetime.combine(today, dtime.max), freq="1m")
                return {"provider": self.name, "dataset": dataset, "rows": df.height,
                        "columns": list(df.columns), "preview": df.head(5).to_dicts()}
            return {"provider": self.name, "dataset": dataset, "rows": 0, "columns": [], "preview": [], "error": "本插件不提供该数据集"}
        except Exception as exc:  # noqa: BLE001
            return {"provider": self.name, "dataset": dataset, "rows": 0, "columns": [], "preview": [], "error": f"{type(exc).__name__}: {exc}"}

    def close(self) -> None:
        for client in (self._sina, self._tencent):
            try:
                client.close()
            except Exception:  # noqa: BLE001
                logger.warning("cnfree 关闭客户端失败", exc_info=False)
