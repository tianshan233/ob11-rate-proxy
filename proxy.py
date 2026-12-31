#!/usr/bin/env python3
"""OneBot v11 反向 WebSocket 防封发消息节流代理（ob11-rate-proxy）。

特性：
- 仅拦截上游（NoneBot）→ 下游（SnowLuma/NapCat）的发送类 Action（含文本与二进制 JSON 帧），其他控制类 API（如 delete_msg）与全部下行事件 0 延迟直通；
- 三级业务优先级（HIGH 二维码 > NORMAL 常规/报错 > LOW 成功回执）+ 同优先级按群 Round-Robin 公平轮询 + 交替防饥饿临期提权 + 满队列高优抢占低优；
- 严格截止时间护栏（统一融合通道 max_age_s 与单次调用 _timeout）：入队准入、冷却后、获取下游写锁超时与写帧前全链路复查，杜绝写锁阻塞导致过期消息/僵尸二维码发出；
- 可选同群低优安全合批（默认关闭，仅建议对不需独立撤回的纯播报通道显式开启）：仅合并无后缀 send_group_msg/send_msg 的纯文本/at/可解析 reply；精确跟踪本会话内部合批 ID，不误吞外部 echo；
- 健壮单活会话切换：先探测/建连上游或验证旧连接活性，拒绝无效候选连接而不踢掉健康旧会话；
- URL 脱敏日志与健康页、双向写锁、禁用 WS 压缩、无帧大小上限、内建 /healthz 健康检查。
"""

from __future__ import annotations

import asyncio
import collections
import dataclasses
import json
import logging
import math
import os
import random
import re
import signal
import sys
import time
import urllib.parse
import uuid
from pathlib import Path
from typing import Any

from websockets.asyncio.client import ClientConnection, connect as ws_connect
from websockets.asyncio.server import ServerConnection, serve as ws_serve
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosed, InvalidStatus
from websockets.http11 import Request, Response
from websockets.protocol import State

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)-5s [%(name)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
LOG = logging.getLogger("ob11-rate-proxy")

PRIO_HIGH = 0
PRIO_NORMAL = 1
PRIO_LOW = 2
PRIO_NAMES = {PRIO_HIGH: "HIGH", PRIO_NORMAL: "NORMAL", PRIO_LOW: "LOW"}
MERGE_ECHO_PREFIX = "__ob11_merge__:"

SEND_ACTIONS: frozenset[str] = frozenset(
    {
        "send_msg",
        "send_group_msg",
        "send_private_msg",
        "send_forward_msg",
        "send_group_forward_msg",
        "send_private_forward_msg",
        "send_group_ai_record",
        "send_flash_msg",
        "send_poke",
        "send_ark_share",
        "send_tuwen_ark",
        "send_group_ark_share",
        "send_custom_face",
        "send_qzone_msg",
        "group_poke",
        "friend_poke",
        "forward_group_single_msg",
        "forward_friend_single_msg",
        "upload_group_file",
        "upload_private_file",
        "send_group_notice",
        "_send_group_notice",
    }
)

# 仅允许精确无后缀的标准群发动作参与合批，避免改变 _async / _rate_limited 语义
EXACT_MERGEABLE_ACTIONS: frozenset[str] = frozenset({"send_group_msg", "send_msg"})
ALLOWED_MERGE_PARAM_KEYS: frozenset[str] = frozenset(
    {"group_id", "message", "message_type", "auto_escape", "_timeout"}
)
SAFE_MERGE_SEG_TYPES: frozenset[str] = frozenset({"text", "at", "reply"})

FORWARDED_HEADER_WHITELIST: frozenset[str] = frozenset(
    {"x-self-id", "x-client-role", "authorization"}
)

DEFAULT_HIGH_KEYWORDS: tuple[str, ...] = (
    "有效期为",
    "二维码有效期",
    "超时请勿继续",
    "请使用v/z扫描",
)

DEFAULT_LOW_KEYWORDS: tuple[str, ...] = (
    "投币成功！",
    "使用成功！",
    "已为您提交投币",
    "本次已自动忽略",
    "检测到您已成功取",
    "退款成功",
    "已超时，请重新获取",
)

DEFAULT_LOW_REGEXES: tuple[str, ...] = (
    r"^\s*\d+(?:\.\d+)?\s*成功\s*$",
    r"，余\s*-?\d",
    r"已给\s*\d+\s*添加了",
)


def sanitize_url(url: str) -> str:
    """脱敏 URL：移除 userinfo、query、fragment 及路径（仅保留 scheme://host[:port]），防止凭据泄露到日志与 /healthz。"""
    try:
        sp = urllib.parse.urlsplit(url)
        host = sp.hostname or ""
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        port = f":{sp.port}" if sp.port is not None else ""
        if sp.scheme and host:
            return f"{sp.scheme}://{host}{port}"
    except ValueError:
        pass
    return "<redacted-url>"


def unescape_cq_text(text: str) -> str:
    """按 OneBot v11 字符串消息规范还原普通文本中的 CQ 实体转义（&amp; 最后解码防二次反转义）。"""
    return (
        text.replace("&#91;", "[")
        .replace("&#93;", "]")
        .replace("&#44;", ",")
        .replace("&amp;", "&")
    )


def normalize_action(action: str) -> str:
    """剥离 OneBot 常见异步/限速后缀，便于统一匹配发送类动作。"""
    norm = action.strip()
    changed = True
    while changed:
        changed = False
        for suffix in ("_async", "_rate_limited"):
            if norm.endswith(suffix) and len(norm) > len(suffix):
                norm = norm[: -len(suffix)]
                changed = True
    return norm


def is_send_action(action: Any) -> bool:
    return isinstance(action, str) and normalize_action(action) in SEND_ACTIONS


def extract_target_key(params: Any) -> str:
    if isinstance(params, dict):
        gid = params.get("group_id")
        if gid is not None and str(gid) != "":
            return f"group:{gid}"
        uid = params.get("user_id")
        if uid is not None and str(uid) != "":
            return f"user:{uid}"
    return "_other"


def extract_request_timeout(parsed: dict[str, Any]) -> float | None:
    """提取 NoneBot v11 / OneBot 单次调用 _timeout（兼容 params._timeout 与顶层 _timeout）。"""
    candidates: list[Any] = []
    params = parsed.get("params")
    if isinstance(params, dict) and "_timeout" in params:
        candidates.append(params.get("_timeout"))
    if "_timeout" in parsed:
        candidates.append(parsed.get("_timeout"))
    for val in candidates:
        if isinstance(val, bool) or val is None:
            continue
        try:
            f = float(val)
        except (TypeError, ValueError):
            continue
        if math.isfinite(f) and f > 0.0:
            return f
    return None


def compute_deadline(
    now: float,
    max_age_s: float,
    req_timeout_s: float | None,
    timeout_reserve_s: float,
) -> float:
    """计算单调时钟绝对截止时间：取通道 max_age_s 与单次 _timeout（扣除回包余量）的较早者。"""
    deadline = now + max_age_s
    if req_timeout_s is not None:
        reserve = min(timeout_reserve_s, req_timeout_s * 0.25)
        effective_budget = max(0.0, req_timeout_s - reserve)
        deadline = min(deadline, now + effective_budget)
    return deadline


def inspect_message_content(params: Any) -> tuple[bool, str]:
    """从 OneBot v11 message 参数提取 (是否含图片, 拼接纯文本)，不做大体积复制。"""
    if not isinstance(params, dict):
        return False, ""
    msg = params.get("message")
    has_image = False
    texts: list[str] = []

    if isinstance(msg, str):
        if "[CQ:image," in msg:
            has_image = True
        texts.append(msg[:1024])
    elif isinstance(msg, list):
        for seg in msg:
            if not isinstance(seg, dict):
                continue
            seg_type = seg.get("type")
            if seg_type == "image":
                has_image = True
            elif seg_type == "text":
                data = seg.get("data")
                if isinstance(data, dict):
                    t = data.get("text")
                    if isinstance(t, str) and t:
                        texts.append(t[:512])
    elif isinstance(msg, dict):
        if msg.get("type") == "image":
            has_image = True
        elif msg.get("type") == "text":
            data = msg.get("data")
            if isinstance(data, dict) and isinstance(data.get("text"), str):
                texts.append(data["text"][:512])

    return has_image, "".join(texts)


class MessageSenderCache:
    """定长 LRU 缓存：记录入站群消息 message_id -> (group_id, user_id)，用于合批时把 reply 无损转为 @发送者。"""

    def __init__(self, max_entries: int = 2000) -> None:
        self._max_entries = max(16, max_entries)
        self._data: collections.OrderedDict[str, tuple[str, str]] = collections.OrderedDict()

    def record(self, message_id: Any, group_id: Any, user_id: Any) -> None:
        if message_id is None or group_id is None or user_id is None:
            return
        mid = str(message_id)
        gid = str(group_id)
        uid = str(user_id)
        if not mid or not gid or not uid:
            return
        self._data[mid] = (gid, uid)
        self._data.move_to_end(mid)
        while len(self._data) > self._max_entries:
            self._data.popitem(last=False)

    def lookup_user(self, message_id: Any, group_id: Any) -> str | None:
        if message_id is None or group_id is None:
            return None
        entry = self._data.get(str(message_id))
        if entry is None:
            return None
        cached_gid, cached_uid = entry
        if cached_gid != str(group_id):
            return None
        return cached_uid


@dataclasses.dataclass(frozen=True)
class CoalesceRules:
    """同群低优消息合批规则（默认关闭；合批后多条消息共享单个真实 message_id，仅对无需独立撤回的播报通道开启）。"""

    enabled: bool = False
    max_merge_count: int = 4
    max_merge_chars: int = 1500
    separator: str = "\n────────\n"
    sender_cache_size: int = 2000

    def validate(self, ch_name: str) -> None:
        if self.max_merge_count < 2:
            raise ValueError(f"{ch_name}: coalesce.max_merge_count must be >= 2")
        if self.max_merge_chars < 100:
            raise ValueError(f"{ch_name}: coalesce.max_merge_chars must be >= 100")


def extract_mergeable_segments(
    action: str,
    params: Any,
    priority: int,
    sender_cache: MessageSenderCache,
    is_binary_raw: bool = False,
) -> tuple[Any, list[dict[str, Any]], int] | None:
    """判定该消息是否允许参与同群合批。

    安全铁律：
    - 仅允许 PRIO_LOW、非二进制帧、精确无后缀的 send_group_msg / send_msg(group)，且 params 不含未知扩展字段；
    - 仅允许纯 text / at / reply 段且 auto_escape 为假；含 image/video/file/CQ 码字符串一律不合批；
    - 字符串消息按 OneBot v11 规范还原 CQ 文本实体转义后再转数组；
    - 若带 reply 段，必须能在 sender_cache 中查到同群原发送者以无损转为 @user_id，查不到则不合批。
    """
    if priority != PRIO_LOW or is_binary_raw:
        return None
    if action.strip() not in EXACT_MERGEABLE_ACTIONS or not isinstance(params, dict):
        return None
    if any(k not in ALLOWED_MERGE_PARAM_KEYS for k in params):
        return None
    if action.strip() == "send_msg":
        mtype = params.get("message_type")
        if mtype is not None and mtype != "group":
            return None
    gid = params.get("group_id")
    if gid is None or str(gid) == "":
        return None
    if params.get("auto_escape"):
        return None

    msg = params.get("message")
    raw_segs: list[dict[str, Any]]
    if isinstance(msg, str):
        if "[CQ:" in msg:
            return None
        raw_segs = [{"type": "text", "data": {"text": unescape_cq_text(msg)}}]
    elif isinstance(msg, list):
        if not msg:
            return None
        raw_segs = []
        for seg in msg:
            if not isinstance(seg, dict):
                return None
            stype = seg.get("type")
            if stype not in SAFE_MERGE_SEG_TYPES:
                return None
            raw_segs.append(seg)
    else:
        return None

    out_segs: list[dict[str, Any]] = []
    char_len = 0
    existing_at_qqs: set[str] = set()
    for seg in raw_segs:
        if seg.get("type") == "at":
            data = seg.get("data")
            if isinstance(data, dict) and data.get("qq") is not None:
                qq_s = str(data["qq"]).strip()
                if qq_s:
                    existing_at_qqs.add(qq_s)

    for seg in raw_segs:
        stype = seg.get("type")
        data = seg.get("data") if isinstance(seg.get("data"), dict) else {}
        if stype == "reply":
            reply_id = data.get("id")
            sender_uid = sender_cache.lookup_user(reply_id, gid)
            if sender_uid is None:
                return None
            if sender_uid not in existing_at_qqs:
                out_segs.append({"type": "at", "data": {"qq": sender_uid}})
                out_segs.append({"type": "text", "data": {"text": " "}})
                existing_at_qqs.add(sender_uid)
                char_len += len(sender_uid) + 2
        elif stype == "text":
            t = data.get("text")
            if not isinstance(t, str):
                return None
            out_segs.append({"type": "text", "data": {"text": t}})
            char_len += len(t)
        elif stype == "at":
            qq = data.get("qq")
            if qq is None or not str(qq).strip():
                return None
            qq_str = str(qq).strip()
            out_segs.append({"type": "at", "data": {"qq": qq_str}})
            char_len += len(qq_str) + 2

    if not out_segs:
        return None
    return gid, out_segs, char_len


def build_merged_group_send_frame(
    group_id: Any,
    batch_segments: list[list[dict[str, Any]]],
    separator: str,
    internal_echo: str,
) -> str:
    merged: list[dict[str, Any]] = []
    for idx, segs in enumerate(batch_segments):
        if idx > 0:
            merged.append({"type": "text", "data": {"text": separator}})
        merged.extend(segs)
    return json.dumps(
        {
            "action": "send_group_msg",
            "params": {
                "group_id": group_id,
                "message": merged,
            },
            "echo": internal_echo,
        },
        ensure_ascii=False,
    )


@dataclasses.dataclass(frozen=True)
class PriorityRules:
    enabled: bool = True
    high_if_has_image: bool = True
    high_keywords: tuple[str, ...] = DEFAULT_HIGH_KEYWORDS
    low_keywords: tuple[str, ...] = DEFAULT_LOW_KEYWORDS
    low_regexes: tuple[str, ...] = DEFAULT_LOW_REGEXES
    aging_promote_s: float = 12.0

    def compile_regexes(self) -> tuple[re.Pattern[str], ...]:
        return tuple(re.compile(pat) for pat in self.low_regexes)


class MessageClassifier:
    """按业务规则将发送动作分为 HIGH(0) / NORMAL(1) / LOW(2)。"""

    def __init__(self, rules: PriorityRules) -> None:
        self.rules = rules
        self._low_patterns = rules.compile_regexes()

    def classify(self, params: Any) -> int:
        if not self.rules.enabled:
            return PRIO_NORMAL
        has_image, text = inspect_message_content(params)
        if self.rules.high_if_has_image and has_image:
            return PRIO_HIGH
        if text:
            for kw in self.rules.high_keywords:
                if kw and kw in text:
                    return PRIO_HIGH
            for kw in self.rules.low_keywords:
                if kw and kw in text:
                    return PRIO_LOW
            stripped = text.strip()
            for pat in self._low_patterns:
                if pat.search(stripped):
                    return PRIO_LOW
        return PRIO_NORMAL


def build_upstream_uri(configured_url: str, downstream_path: str) -> str:
    """安全拼接上游 URL 与下游请求路径/查询串，避免重复拼接已有路径。"""
    up = urllib.parse.urlsplit(configured_url)
    down = urllib.parse.urlsplit(downstream_path or "/")
    path = up.path if up.path not in ("", "/") else (down.path or "/")
    if up.query and down.query:
        query = f"{up.query}&{down.query}"
    else:
        query = up.query or down.query
    return urllib.parse.urlunsplit((up.scheme, up.netloc, path, query, ""))


def extract_forward_headers(
    req_headers: Any,
) -> tuple[dict[str, str], str, list[str] | None]:
    """按大小写不敏感白名单提取握手头、User-Agent 与可选子协议。"""
    forwarded: dict[str, str] = {}
    user_agent = "OneBot"
    subprotocols: list[str] | None = None
    if req_headers is None:
        return forwarded, user_agent, subprotocols
    items = req_headers.raw_items() if hasattr(req_headers, "raw_items") else req_headers.items()
    for k, v in items:
        kl = k.lower()
        if kl in FORWARDED_HEADER_WHITELIST:
            forwarded[k] = v
        elif kl == "user-agent" and v:
            user_agent = v
        elif kl == "sec-websocket-protocol" and v:
            subprotocols = [p.strip() for p in v.split(",") if p.strip()]
    return forwarded, user_agent, subprotocols


def make_overload_echo_payload(echo: Any, reason: str, as_bytes: bool = False) -> str | bytes:
    txt = json.dumps(
        {
            "status": "failed",
            "retcode": 10004,
            "data": None,
            "message": f"ob11-rate-proxy: {reason}",
            "wording": "发消息队列拥堵或等待超时已丢弃",
            "echo": echo,
        },
        ensure_ascii=False,
    )
    return txt.encode("utf-8") if as_bytes else txt


def decode_json_frame(raw: str | bytes) -> tuple[Any, bool]:
    """尝试将 str 或 UTF-8 bytes 帧解析为 JSON，返回 (parsed_or_None, is_binary)。"""
    is_bin = isinstance(raw, (bytes, bytearray))
    try:
        text = raw.decode("utf-8") if is_bin else raw
        return json.loads(text), is_bin
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None, is_bin


@dataclasses.dataclass(frozen=True)
class ChannelConfig:
    name: str
    listen_host: str
    listen_port: int
    upstream_url: str
    base_interval_s: float = 2.0
    burst_interval_s: float | None = None
    burst_enter_queue: int = 4
    burst_exit_queue: int = 1
    jitter_s: float = 0.3
    max_queue_size: int = 12
    max_est_wait_s: float = 20.0
    max_age_s: float = 22.0
    timeout_reserve_s: float = 0.5
    upstream_open_timeout_s: float = 8.0
    upstream_close_timeout_s: float = 5.0
    upstream_ping_interval_s: float | None = 20.0
    upstream_ping_timeout_s: float | None = 20.0
    downstream_ping_interval_s: float | None = 20.0
    downstream_ping_timeout_s: float | None = 30.0
    priority: PriorityRules = dataclasses.field(default_factory=PriorityRules)
    coalesce: CoalesceRules = dataclasses.field(default_factory=CoalesceRules)

    def validate(self) -> None:
        if self.base_interval_s < 0:
            raise ValueError(f"{self.name}: base_interval_s must be >= 0")
        eff_min = self.base_interval_s
        if self.burst_interval_s is not None:
            if self.burst_interval_s < 0 or self.burst_interval_s > self.base_interval_s:
                raise ValueError(
                    f"{self.name}: burst_interval_s must be in [0, base_interval_s]"
                )
            eff_min = self.burst_interval_s
            if self.burst_enter_queue < 1:
                raise ValueError(f"{self.name}: burst_enter_queue must be >= 1")
            if self.burst_exit_queue < 0 or self.burst_exit_queue >= self.burst_enter_queue:
                raise ValueError(
                    f"{self.name}: burst_exit_queue must be in [0, burst_enter_queue)"
                )
        if self.jitter_s < 0 or self.jitter_s > eff_min:
            raise ValueError(f"{self.name}: jitter_s must be in [0, min_interval_s]")
        if self.max_queue_size < 1:
            raise ValueError(f"{self.name}: max_queue_size must be >= 1")
        if self.max_est_wait_s <= 0 or self.max_age_s <= 0:
            raise ValueError(f"{self.name}: max_est_wait_s and max_age_s must be > 0")
        if self.timeout_reserve_s < 0:
            raise ValueError(f"{self.name}: timeout_reserve_s must be >= 0")
        if self.priority.aging_promote_s <= 0:
            raise ValueError(f"{self.name}: priority.aging_promote_s must be > 0")
        self.priority.compile_regexes()
        self.coalesce.validate(self.name)


@dataclasses.dataclass
class QueuedSend:
    raw: str | bytes
    action: str
    params: Any
    target_key: str
    priority: int
    has_echo: bool
    echo: Any
    enqueued_at: float
    deadline_at: float
    is_binary: bool = False


class _RoundRobinTier:
    """单个优先级层内的按目标（群/私聊）Round-Robin 公平轮询队列。"""

    def __init__(self) -> None:
        self._buckets: dict[str, collections.deque[QueuedSend]] = {}
        self._order: collections.deque[str] = collections.deque()
        self._size: int = 0

    @property
    def size(self) -> int:
        return self._size

    def put_nowait(self, item: QueuedSend) -> None:
        bucket = self._buckets.get(item.target_key)
        if bucket is None:
            bucket = collections.deque()
            self._buckets[item.target_key] = bucket
            self._order.append(item.target_key)
        bucket.append(item)
        self._size += 1

    def pop_next(self) -> QueuedSend:
        key = self._order.popleft()
        bucket = self._buckets[key]
        item = bucket.popleft()
        self._size -= 1
        if bucket:
            self._order.append(key)
        else:
            del self._buckets[key]
        return item

    def peek_bucket_head(self, target_key: str) -> QueuedSend | None:
        bucket = self._buckets.get(target_key)
        return bucket[0] if bucket else None

    def pop_bucket_head(self, target_key: str) -> QueuedSend | None:
        bucket = self._buckets.get(target_key)
        if not bucket:
            return None
        item = bucket.popleft()
        self._size -= 1
        if not bucket:
            del self._buckets[target_key]
            self._order.remove(target_key)
        return item

    def pop_aged(self, now: float, threshold_s: float) -> QueuedSend | None:
        """若存在等待超阈值的最老队首消息，取出以防饥饿。"""
        oldest_key: str | None = None
        oldest_ts = float("inf")
        for key, bucket in self._buckets.items():
            head_ts = bucket[0].enqueued_at
            if now - head_ts >= threshold_s and head_ts < oldest_ts:
                oldest_ts = head_ts
                oldest_key = key
        if oldest_key is None:
            return None
        bucket = self._buckets[oldest_key]
        item = bucket.popleft()
        self._size -= 1
        if not bucket:
            del self._buckets[oldest_key]
            self._order.remove(oldest_key)
        return item

    def evict_newest(self) -> QueuedSend | None:
        """在队列满时淘汰本层最新入队的一条消息，为高优消息腾位。"""
        newest_key: str | None = None
        newest_ts = float("-inf")
        for key, bucket in self._buckets.items():
            tail_ts = bucket[-1].enqueued_at
            if tail_ts >= newest_ts:
                newest_ts = tail_ts
                newest_key = key
        if newest_key is None:
            return None
        bucket = self._buckets[newest_key]
        item = bucket.pop()
        self._size -= 1
        if not bucket:
            del self._buckets[newest_key]
            self._order.remove(newest_key)
        return item

    def clear_all(self) -> list[QueuedSend]:
        dropped: list[QueuedSend] = []
        while self._order:
            key = self._order.popleft()
            dropped.extend(self._buckets.pop(key, ()))
        self._buckets.clear()
        self._size = 0
        return dropped


class PriorityFairSendQueue:
    """三级优先级 + 同级按群 Round-Robin 公平轮询 + 交替临期提权 + 同群合批辅助。"""

    def __init__(self, aging_promote_s: float = 12.0) -> None:
        self._aging_promote_s = aging_promote_s
        self._tiers: tuple[_RoundRobinTier, _RoundRobinTier, _RoundRobinTier] = (
            _RoundRobinTier(),
            _RoundRobinTier(),
            _RoundRobinTier(),
        )
        self._non_empty = asyncio.Event()
        self._last_was_aged_promo: bool = False

    @property
    def total_size(self) -> int:
        return self._tiers[0].size + self._tiers[1].size + self._tiers[2].size

    def tier_sizes(self) -> dict[str, int]:
        return {
            "high": self._tiers[PRIO_HIGH].size,
            "normal": self._tiers[PRIO_NORMAL].size,
            "low": self._tiers[PRIO_LOW].size,
        }

    def count_ahead_of(self, priority: int) -> int:
        """统计排在该优先级之前（含同级）的排队消息总数，用于准确估算等待时间。"""
        return sum(self._tiers[p].size for p in range(priority + 1))

    def put_nowait(self, item: QueuedSend) -> None:
        self._tiers[item.priority].put_nowait(item)
        self._non_empty.set()

    def evict_lower_priority(self, incoming_priority: int) -> QueuedSend | None:
        """当高优消息遭遇满队列时，从更低优先级层（先 LOW 后 NORMAL）淘汰一条最新消息。"""
        for p in range(PRIO_LOW, incoming_priority, -1):
            evicted = self._tiers[p].evict_newest()
            if evicted is not None:
                if self.total_size == 0:
                    self._non_empty.clear()
                return evicted
        return None

    async def wait_non_empty(self) -> None:
        while self.total_size == 0:
            self._non_empty.clear()
            await self._non_empty.wait()

    def pop_nowait(self, now: float | None = None) -> QueuedSend | None:
        if self.total_size == 0:
            self._non_empty.clear()
            return None

        cur = time.monotonic() if now is None else now
        item: QueuedSend | None = None

        # 1. 优先抢救临期 HIGH，避免 aged LOW 压过 aged HIGH
        if self._tiers[PRIO_HIGH].size > 0:
            aged_high = self._tiers[PRIO_HIGH].pop_aged(cur, self._aging_promote_s)
            if aged_high is not None:
                item = aged_high
                self._last_was_aged_promo = False

        # 2. 交替防饥饿：上一条不是低优临期提权时，最多放行 1 条临期 NORMAL/LOW
        if item is None and not self._last_was_aged_promo:
            for p in (PRIO_NORMAL, PRIO_LOW):
                if self._tiers[p].size > 0:
                    aged = self._tiers[p].pop_aged(cur, self._aging_promote_s)
                    if aged is not None:
                        item = aged
                        self._last_was_aged_promo = True
                        break

        # 3. 常规优先级轮询：HIGH -> NORMAL -> LOW
        if item is None:
            for p in (PRIO_HIGH, PRIO_NORMAL, PRIO_LOW):
                if self._tiers[p].size > 0:
                    item = self._tiers[p].pop_next()
                    self._last_was_aged_promo = False
                    break

        if self.total_size == 0:
            self._non_empty.clear()
        return item

    def pop_same_target_low_extra(
        self,
        target_key: str,
        first_char_len: int,
        coalesce: CoalesceRules,
        sender_cache: MessageSenderCache,
        now: float,
    ) -> tuple[list[tuple[QueuedSend, list[dict[str, Any]]]], list[QueuedSend]]:
        """严格按同群 FIFO 顺序，从 LOW 层提取同群后续可安全合批的条目；遇到不可合批条目立即停止以保序。"""
        tier = self._tiers[PRIO_LOW]
        accepted: list[tuple[QueuedSend, list[dict[str, Any]]]] = []
        expired: list[QueuedSend] = []
        running_chars = first_char_len
        sep_len = len(coalesce.separator)

        while len(accepted) + 1 < coalesce.max_merge_count:
            head = tier.peek_bucket_head(target_key)
            if head is None:
                break
            if now > head.deadline_at:
                popped = tier.pop_bucket_head(target_key)
                if popped is not None:
                    expired.append(popped)
                continue
            extracted = extract_mergeable_segments(
                head.action,
                head.params,
                head.priority,
                sender_cache,
                is_binary_raw=head.is_binary,
            )
            if extracted is None:
                break
            _, segs, seg_chars = extracted
            if running_chars + sep_len + seg_chars > coalesce.max_merge_chars:
                break
            popped = tier.pop_bucket_head(target_key)
            if popped is None:
                break
            accepted.append((popped, segs))
            running_chars += sep_len + seg_chars

        if self.total_size == 0:
            self._non_empty.clear()
        return accepted, expired

    async def get(self) -> QueuedSend:
        await self.wait_non_empty()
        item = self.pop_nowait()
        assert item is not None
        return item

    def clear_all(self) -> list[QueuedSend]:
        dropped: list[QueuedSend] = []
        for tier in self._tiers:
            dropped.extend(tier.clear_all())
        self._non_empty.clear()
        return dropped


class ChannelPacer:
    """通道级持久化带锁节流器（跨重连保留冷却状态，支持平峰/高峰滞回双档切换）。"""

    def __init__(
        self,
        base_interval_s: float,
        jitter_s: float,
        burst_interval_s: float | None = None,
        burst_enter_queue: int = 4,
        burst_exit_queue: int = 1,
    ) -> None:
        self.base_interval_s = base_interval_s
        self.burst_interval_s = burst_interval_s
        self.burst_enter_queue = burst_enter_queue
        self.burst_exit_queue = burst_exit_queue
        self.jitter_s = jitter_s
        self.in_burst: bool = False
        self.last_send_monotonic: float = 0.0
        self.lock = asyncio.Lock()

    def update_gear(self, queue_depth: int) -> bool:
        """按滞回阈值平滑切换平峰/高峰档位，返回是否发生档位切换。"""
        if self.burst_interval_s is None:
            return False
        prev = self.in_burst
        if not self.in_burst and queue_depth >= self.burst_enter_queue:
            self.in_burst = True
        elif self.in_burst and queue_depth <= self.burst_exit_queue:
            self.in_burst = False
        return self.in_burst != prev

    @property
    def active_interval_s(self) -> float:
        if self.in_burst and self.burst_interval_s is not None:
            return self.burst_interval_s
        return self.base_interval_s

    def remaining_cooldown(self, now: float | None = None) -> float:
        if self.last_send_monotonic <= 0.0:
            return 0.0
        cur = time.monotonic() if now is None else now
        return max(0.0, self.active_interval_s - (cur - self.last_send_monotonic))

    def next_target_interval(self) -> float:
        base = self.active_interval_s
        if self.jitter_s <= 0.0:
            return base
        return max(0.0, base + random.uniform(-self.jitter_s, self.jitter_s))


@dataclasses.dataclass
class ChannelStats:
    connected: bool = False
    sessions_total: int = 0
    sent_throttled: int = 0
    sent_high: int = 0
    sent_normal: int = 0
    sent_low: int = 0
    merged_batches: int = 0
    merged_saved_sends: int = 0
    forwarded_direct: int = 0
    events_upstream: int = 0
    dropped_overload: int = 0
    dropped_evicted: int = 0
    dropped_expired: int = 0
    dropped_disconnect: int = 0
    last_self_id: str = ""


class ActiveSession:
    """单条成对 WS 会话，支持被新连接抢占关闭。"""

    def __init__(
        self,
        downstream_ws: ServerConnection,
        queue: PriorityFairSendQueue,
    ) -> None:
        self.downstream_ws = downstream_ws
        self.upstream_ws: ClientConnection | None = None
        self.queue = queue
        self.abort_event = asyncio.Event()
        self.done = asyncio.Event()

    def trigger_abort(self) -> None:
        self.abort_event.set()


def _is_ws_open(ws: Any) -> bool:
    """检查 websockets 连接是否仍处于 OPEN 状态。"""
    state = getattr(ws, "state", None)
    if state is not None:
        return state is State.OPEN
    return getattr(ws, "close_code", None) is None


def validate_upstream_ws_url(ch_name: str, url: str) -> None:
    """加载配置时校验 upstream_url 必须为 ws:// 或 wss://，报错信息仅输出脱敏地址。"""
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme.lower() not in ("ws", "wss") or not parsed.hostname:
        raise ValueError(
            f"{ch_name}: upstream_url must use ws:// or wss:// with valid host ({sanitize_url(url)})"
        )


async def safe_ws_send(ws: Any, lock: asyncio.Lock, payload: str | bytes) -> None:
    async with lock:
        await ws.send(payload)


async def safe_ws_send_before_deadline(
    ws: Any,
    lock: asyncio.Lock,
    payload: str | bytes,
    deadline_at: float,
) -> bool:
    """在绝对截止时间前获取写锁并复检截止时间后发送；若等锁或持锁前已超时，绝不写入并返回 False。"""
    remaining = deadline_at - time.monotonic()
    if remaining <= 0.0:
        return False
    try:
        await asyncio.wait_for(lock.acquire(), timeout=remaining)
    except TimeoutError:
        return False
    try:
        if time.monotonic() > deadline_at:
            return False
        await ws.send(payload)
        return True
    finally:
        lock.release()


class ChannelRuntime:
    def __init__(self, config: ChannelConfig) -> None:
        config.validate()
        self.config = config
        self.pacer = ChannelPacer(
            config.base_interval_s,
            config.jitter_s,
            burst_interval_s=config.burst_interval_s,
            burst_enter_queue=config.burst_enter_queue,
            burst_exit_queue=config.burst_exit_queue,
        )
        self.classifier = MessageClassifier(config.priority)
        self.sender_cache = MessageSenderCache(config.coalesce.sender_cache_size)
        self.stats = ChannelStats()
        self._session_lock = asyncio.Lock()
        self._next_conn_seq: int = 0
        self._active_seq: int = 0
        self._active_session: ActiveSession | None = None
        self._current_queue: PriorityFairSendQueue | None = None

    def snapshot(self) -> dict[str, Any]:
        return {
            "name": self.config.name,
            "listen": f"{self.config.listen_host}:{self.config.listen_port}",
            "upstream": sanitize_url(self.config.upstream_url),
            "base_interval_s": self.config.base_interval_s,
            "burst_interval_s": self.config.burst_interval_s,
            "active_interval_s": self.pacer.active_interval_s,
            "current_gear": "burst" if self.pacer.in_burst else "normal",
            "jitter_s": self.config.jitter_s,
            "connected": self.stats.connected,
            "last_self_id": self.stats.last_self_id,
            "queue_depth": self._current_queue.total_size if self._current_queue else 0,
            "queue_tiers": (
                self._current_queue.tier_sizes()
                if self._current_queue
                else {"high": 0, "normal": 0, "low": 0}
            ),
            "sessions_total": self.stats.sessions_total,
            "sent_throttled": self.stats.sent_throttled,
            "sent_by_priority": {
                "high": self.stats.sent_high,
                "normal": self.stats.sent_normal,
                "low": self.stats.sent_low,
            },
            "merged_batches": self.stats.merged_batches,
            "merged_saved_sends": self.stats.merged_saved_sends,
            "forwarded_direct": self.stats.forwarded_direct,
            "events_upstream": self.stats.events_upstream,
            "dropped_overload": self.stats.dropped_overload,
            "dropped_evicted": self.stats.dropped_evicted,
            "dropped_expired": self.stats.dropped_expired,
            "dropped_disconnect": self.stats.dropped_disconnect,
        }

    async def _connect_upstream_cancellable(
        self,
        upstream_uri: str,
        connect_kwargs: dict[str, Any],
        abort_event: asyncio.Event,
        downstream_ws: ServerConnection,
    ) -> tuple[ClientConnection | None, int | None, str]:
        """建立可被立即中断的上游 WS 连接，同时监听下游提前断开。返回 (ws_or_None, close_code_on_err, err_reason)。"""
        cfg = self.config

        async def _open_upstream() -> ClientConnection:
            return await ws_connect(upstream_uri, **connect_kwargs)

        connect_task = asyncio.create_task(_open_upstream(), name=f"{cfg.name}:connect")
        abort_task = asyncio.create_task(abort_event.wait(), name=f"{cfg.name}:connect_abort")
        down_closed_task = asyncio.create_task(
            downstream_ws.wait_closed(), name=f"{cfg.name}:down_closed"
        )
        done_conn, pending_conn = await asyncio.wait(
            [connect_task, abort_task, down_closed_task],
            return_when=asyncio.FIRST_COMPLETED,
        )

        aborted_or_down_closed = (
            abort_task in done_conn
            or down_closed_task in done_conn
            or abort_event.is_set()
            or not _is_ws_open(downstream_ws)
        )
        if aborted_or_down_closed:
            for t in pending_conn:
                t.cancel()
            await asyncio.gather(*pending_conn, return_exceptions=True)
            if connect_task in done_conn and not connect_task.cancelled() and connect_task.exception() is None:
                ws_extra = connect_task.result()
                await asyncio.gather(ws_extra.close(), return_exceptions=True)
            reason = "aborted" if abort_event.is_set() else "downstream_closed"
            LOG.info("[%s] %s during upstream handshake", cfg.name, reason)
            return None, None, reason

        for t in pending_conn:
            t.cancel()
        await asyncio.gather(*pending_conn, return_exceptions=True)

        try:
            ws = connect_task.result()
        except InvalidStatus as exc:
            status_code = getattr(getattr(exc, "response", None), "status_code", 0)
            close_code = 1008 if status_code in (401, 403) else 1014
            LOG.warning(
                "[%s] upstream rejected handshake upstream=%s status=%s -> closing downstream code=%d",
                cfg.name,
                sanitize_url(upstream_uri),
                status_code,
                close_code,
            )
            return None, close_code, f"upstream HTTP {status_code}"
        except Exception as exc:
            # 严禁输出原始异常文本，避免 InvalidURI 等异常将查询参数/用户信息/路径泄露到日志
            LOG.warning(
                "[%s] upstream connect failed upstream=%s error=%s -> closing downstream code=1014",
                cfg.name,
                sanitize_url(upstream_uri),
                type(exc).__name__,
            )
            return None, 1014, "upstream unreachable"

        if abort_event.is_set() or not _is_ws_open(downstream_ws):
            await asyncio.gather(ws.close(), return_exceptions=True)
            LOG.info("[%s] aborted/closed immediately after upstream connect", cfg.name)
            return None, None, "aborted"

        return ws, None, ""

    async def handle_downstream(self, downstream_ws: ServerConnection) -> None:
        cfg = self.config
        req = downstream_ws.request
        down_path = req.path if req else "/"
        fwd_headers, user_agent, subprotocols = extract_forward_headers(
            req.headers if req else None
        )
        self_id = next(
            (v for k, v in fwd_headers.items() if k.lower() == "x-self-id"),
            "",
        )
        upstream_uri = build_upstream_uri(cfg.upstream_url, down_path)
        queue = PriorityFairSendQueue(aging_promote_s=cfg.priority.aging_promote_s)
        session = ActiveSession(downstream_ws, queue)

        connect_kwargs: dict[str, Any] = {
            "additional_headers": fwd_headers,
            "user_agent_header": user_agent,
            "compression": None,
            "max_size": None,
            "max_queue": 64,
            "open_timeout": cfg.upstream_open_timeout_s,
            "close_timeout": cfg.upstream_close_timeout_s,
            "ping_interval": cfg.upstream_ping_interval_s,
            "ping_timeout": cfg.upstream_ping_timeout_s,
            "proxy": None,
        }
        if subprotocols:
            connect_kwargs["subprotocols"] = subprotocols

        upstream_ws: ClientConnection | None = None
        registered_as_active = False

        # 关键修复（P1-4 & 并发重连竞态）：
        # - 为每次接入分配严格递增序号 conn_seq；
        # - 若现有会话已健康在线（prev.upstream_ws is not None）：绝不先踢旧会话！
        #   先让候选连接在锁外试探上游握手（同时监听 downstream_ws 断开）；
        #   候选握手完成后重拿锁做三重核对（未中止 + 两端仍在线 + conn_seq >= _active_seq），全过才平滑抢占旧会话；
        # - 若无旧会话，或旧会话卡在慢握手尚未建连（prev.upstream_ws is None）：立即中止旧慢握手并登记新会话后建连。
        async with self._session_lock:
            self._next_conn_seq += 1
            conn_seq = self._next_conn_seq
            if not _is_ws_open(downstream_ws):
                return
            prev = self._active_session
            prev_is_established = (
                prev is not None and not prev.done.is_set() and prev.upstream_ws is not None
            )
            if not prev_is_established:
                if prev is not None and not prev.done.is_set():
                    LOG.warning(
                        "[%s] preempting pending/handshaking session (self_id=%s)",
                        cfg.name,
                        self_id or "unknown",
                    )
                    prev.trigger_abort()
                    try:
                        await asyncio.wait_for(prev.done.wait(), timeout=2.0)
                    except asyncio.TimeoutError:
                        LOG.warning("[%s] previous pending session teardown timed out", cfg.name)
                self._active_session = session
                self._active_seq = conn_seq
                self._current_queue = queue
                registered_as_active = True

        down_write_lock = asyncio.Lock()
        up_write_lock = asyncio.Lock()
        direct_down_q: asyncio.Queue[str | bytes] = asyncio.Queue(maxsize=256)
        up_reply_q: asyncio.Queue[str | bytes] = asyncio.Queue(maxsize=512)
        pending_merges: dict[str, tuple[list[Any], float]] = {}
        # 仅记录本会话确实生成并清理/完成的内部合批 ID，避免误吞合法外部以同前缀开头的 echo
        completed_merges: collections.OrderedDict[str, float] = collections.OrderedDict()

        def _remember_completed_merge(internal_id: str, ts: float) -> None:
            completed_merges[internal_id] = ts
            completed_merges.move_to_end(internal_id)
            while len(completed_merges) > 512:
                completed_merges.popitem(last=False)

        def _enqueue_up_reply(frame: str | bytes) -> None:
            try:
                up_reply_q.put_nowait(frame)
            except asyncio.QueueFull:
                raise RuntimeError("upstream reply write queue overflow") from None

        try:
            if not registered_as_active:
                # 已有健康旧会话：先对候选连接试探上游握手，握手失败或下游提前关闭绝不打断旧会话！
                cand_ws, close_code, err_reason = await self._connect_upstream_cancellable(
                    upstream_uri, connect_kwargs, session.abort_event, downstream_ws
                )
                if cand_ws is None:
                    if close_code is not None and _is_ws_open(downstream_ws):
                        await downstream_ws.close(code=close_code, reason=err_reason)
                    return

                # 候选连接握手成功，持锁原子核对活性与连接序号后再决定是否接管
                async with self._session_lock:
                    stale_or_dead = (
                        session.abort_event.is_set()
                        or not _is_ws_open(downstream_ws)
                        or not _is_ws_open(cand_ws)
                        or conn_seq < self._active_seq
                    )
                    if stale_or_dead:
                        LOG.info(
                            "[%s] discarding stale/closed candidate seq=%d active_seq=%d",
                            cfg.name,
                            conn_seq,
                            self._active_seq,
                        )
                        await asyncio.gather(cand_ws.close(), return_exceptions=True)
                        if _is_ws_open(downstream_ws):
                            await asyncio.gather(
                                downstream_ws.close(code=1000, reason="superseded by newer connection"),
                                return_exceptions=True,
                            )
                        return

                    prev = self._active_session
                    if prev is not None and not prev.done.is_set():
                        LOG.warning(
                            "[%s] candidate handshake succeeded; preempting previous session (self_id=%s)",
                            cfg.name,
                            self_id or "unknown",
                        )
                        prev.trigger_abort()
                        try:
                            await asyncio.wait_for(prev.done.wait(), timeout=2.0)
                        except asyncio.TimeoutError:
                            LOG.warning("[%s] previous session teardown timed out after 2s", cfg.name)
                    if not _is_ws_open(downstream_ws) or not _is_ws_open(cand_ws):
                        await asyncio.gather(cand_ws.close(), return_exceptions=True)
                        return
                    self._active_session = session
                    self._active_seq = conn_seq
                    self._current_queue = queue
                    session.upstream_ws = cand_ws
                    registered_as_active = True
                    upstream_ws = cand_ws
            else:
                if session.abort_event.is_set() or not _is_ws_open(downstream_ws):
                    return
                cand_ws, close_code, err_reason = await self._connect_upstream_cancellable(
                    upstream_uri, connect_kwargs, session.abort_event, downstream_ws
                )
                if cand_ws is None:
                    if close_code is not None and _is_ws_open(downstream_ws):
                        await downstream_ws.close(code=close_code, reason=err_reason)
                    return
                async with self._session_lock:
                    if (
                        self._active_session is not session
                        or session.abort_event.is_set()
                        or not _is_ws_open(downstream_ws)
                        or not _is_ws_open(cand_ws)
                    ):
                        await asyncio.gather(cand_ws.close(), return_exceptions=True)
                        return
                    session.upstream_ws = cand_ws
                    upstream_ws = cand_ws

            if session.abort_event.is_set():
                return

            self.stats.sessions_total += 1
            if self_id:
                self.stats.last_self_id = self_id
            self.stats.connected = True
            LOG.info(
                "[%s] paired WS established self_id=%s upstream=%s interval=%.2fs+-%.2fs coalesce=%s",
                cfg.name,
                self_id or "unknown",
                sanitize_url(upstream_uri),
                cfg.base_interval_s,
                cfg.jitter_s,
                cfg.coalesce.enabled,
            )

            async def direct_down_writer() -> str:
                while True:
                    raw_direct = await direct_down_q.get()
                    await safe_ws_send(downstream_ws, down_write_lock, raw_direct)
                    self.stats.forwarded_direct += 1

            async def up_reply_writer() -> str:
                while True:
                    reply_frame = await up_reply_q.get()
                    await safe_ws_send(upstream_ws, up_write_lock, reply_frame)

            async def down_to_up() -> str:
                async for raw in downstream_ws:
                    if cfg.coalesce.enabled:
                        is_bin = isinstance(raw, (bytes, bytearray))
                        raw_str_hint = (
                            raw.decode("utf-8", errors="ignore") if is_bin else raw
                        )
                        if (pending_merges or completed_merges) and MERGE_ECHO_PREFIX in raw_str_hint:
                            resp_obj, resp_is_bin = decode_json_frame(raw)
                            if isinstance(resp_obj, dict):
                                r_echo = resp_obj.get("echo")
                                if isinstance(r_echo, str):
                                    if r_echo in pending_merges:
                                        orig_echos, _ = pending_merges.pop(r_echo)
                                        _remember_completed_merge(r_echo, time.monotonic())
                                        for orig in orig_echos:
                                            fan_obj = dict(resp_obj)
                                            fan_obj["echo"] = orig
                                            out_txt = json.dumps(fan_obj, ensure_ascii=False)
                                            await safe_ws_send(
                                                upstream_ws,
                                                up_write_lock,
                                                out_txt.encode("utf-8") if resp_is_bin else out_txt,
                                            )
                                            self.stats.events_upstream += 1
                                        continue
                                    if r_echo in completed_merges:
                                        LOG.warning(
                                            "[%s] swallowed late internal merge echo=%s",
                                            cfg.name,
                                            r_echo,
                                        )
                                        continue

                        if '"group"' in raw_str_hint and '"message_id"' in raw_str_hint:
                            ev, _ = decode_json_frame(raw)
                            if (
                                isinstance(ev, dict)
                                and ev.get("post_type") == "message"
                                and ev.get("message_type") == "group"
                            ):
                                self.sender_cache.record(
                                    ev.get("message_id"),
                                    ev.get("group_id"),
                                    ev.get("user_id"),
                                )

                    await safe_ws_send(upstream_ws, up_write_lock, raw)
                    self.stats.events_upstream += 1
                return "downstream_eof"

            async def up_to_down() -> str:
                async for raw in upstream_ws:
                    # 关键修复（P1）：收帧即计时，且将直通写帧与失败回包解耦至独立有界写队列，
                    # 绝不让慢控制帧阻塞读取循环而重新计时后续发送请求！
                    received_at = time.monotonic()
                    parsed, is_bin = decode_json_frame(raw)
                    if not isinstance(parsed, dict) or not is_send_action(parsed.get("action")):
                        try:
                            direct_down_q.put_nowait(raw)
                        except asyncio.QueueFull:
                            raise RuntimeError("direct downstream write queue overflow") from None
                        continue

                    action = str(parsed["action"])
                    params = parsed.get("params")
                    target_key = extract_target_key(params)
                    prio = self.classifier.classify(params)
                    has_echo = "echo" in parsed and parsed["echo"] is not None
                    echo_val = parsed.get("echo")
                    now = received_at

                    # 融合单次调用 _timeout 与通道 max_age_s 计算绝对截止时间
                    req_timeout = extract_request_timeout(parsed)
                    deadline_at = compute_deadline(
                        now, cfg.max_age_s, req_timeout, cfg.timeout_reserve_s
                    )

                    will_burst = self.pacer.in_burst or (
                        cfg.burst_interval_s is not None
                        and (queue.total_size + 1) >= cfg.burst_enter_queue
                    )
                    est_interval = (
                        cfg.burst_interval_s
                        if (will_burst and cfg.burst_interval_s is not None)
                        else cfg.base_interval_s
                    )
                    ahead = queue.count_ahead_of(prio)
                    est_wait = ahead * est_interval + self.pacer.remaining_cooldown(now)

                    if est_wait > cfg.max_est_wait_s or (now + est_wait) > deadline_at:
                        self.stats.dropped_overload += 1
                        LOG.warning(
                            "[%s] drop_overload prio=%s action=%s target=%s echo=%s ahead=%d est_wait=%.3fs budget=%.3fs",
                            cfg.name,
                            PRIO_NAMES[prio],
                            action,
                            target_key,
                            echo_val,
                            ahead,
                            est_wait,
                            max(0.0, deadline_at - now),
                        )
                        if has_echo:
                            err_frame = make_overload_echo_payload(
                                echo_val, "queue overloaded or exceeds request timeout", as_bytes=is_bin
                            )
                            _enqueue_up_reply(err_frame)
                        continue

                    if queue.total_size >= cfg.max_queue_size:
                        evicted = queue.evict_lower_priority(prio)
                        if evicted is None:
                            self.stats.dropped_overload += 1
                            LOG.warning(
                                "[%s] drop_full prio=%s action=%s target=%s echo=%s qdepth=%d",
                                cfg.name,
                                PRIO_NAMES[prio],
                                action,
                                target_key,
                                echo_val,
                                queue.total_size,
                            )
                            if has_echo:
                                err_frame = make_overload_echo_payload(
                                    echo_val, "queue full", as_bytes=is_bin
                                )
                                _enqueue_up_reply(err_frame)
                            continue
                        self.stats.dropped_evicted += 1
                        LOG.warning(
                            "[%s] evicted_for_higher_prio evicted_prio=%s evicted_echo=%s incoming_prio=%s",
                            cfg.name,
                            PRIO_NAMES[evicted.priority],
                            evicted.echo,
                            PRIO_NAMES[prio],
                        )
                        if evicted.has_echo:
                            err_frame = make_overload_echo_payload(
                                evicted.echo,
                                "evicted by higher priority message",
                                as_bytes=evicted.is_binary,
                            )
                            _enqueue_up_reply(err_frame)

                    queue.put_nowait(
                        QueuedSend(
                            raw=raw,
                            action=action,
                            params=params if prio == PRIO_LOW else None,
                            target_key=target_key,
                            priority=prio,
                            has_echo=has_echo,
                            echo=echo_val,
                            enqueued_at=now,
                            deadline_at=deadline_at,
                            is_binary=is_bin,
                        )
                    )
                    if self.pacer.update_gear(queue.total_size):
                        LOG.info(
                            "[%s] gear_switch -> %s (interval=%.2fs, qdepth=%d)",
                            cfg.name,
                            "burst" if self.pacer.in_burst else "normal",
                            self.pacer.active_interval_s,
                            queue.total_size,
                        )
                return "upstream_eof"

            def _prune_stale_pending_merges(now_ts: float) -> None:
                if len(pending_merges) <= 64:
                    return
                stale = [k for k, (_, ts) in pending_merges.items() if now_ts - ts > 120.0]
                for k in stale:
                    pending_merges.pop(k, None)
                    _remember_completed_merge(k, now_ts)

            async def _fail_expired_items(items: list[QueuedSend], reason: str) -> None:
                now_f = time.monotonic()
                for it in items:
                    self.stats.dropped_expired += 1
                    LOG.warning(
                        "[%s] drop_expired reason=%s prio=%s action=%s target=%s echo=%s age_ms=%d",
                        cfg.name,
                        reason,
                        PRIO_NAMES[it.priority],
                        it.action,
                        it.target_key,
                        it.echo,
                        int((now_f - it.enqueued_at) * 1000),
                    )
                    if it.has_echo:
                        err_frame = make_overload_echo_payload(
                            it.echo, reason, as_bytes=it.is_binary
                        )
                        _enqueue_up_reply(err_frame)

            async def queue_consumer() -> str:
                while True:
                    await queue.wait_non_empty()

                    async with self.pacer.lock:
                        if self.pacer.update_gear(queue.total_size):
                            LOG.info(
                                "[%s] gear_switch -> %s (interval=%.2fs, qdepth=%d)",
                                cfg.name,
                                "burst" if self.pacer.in_burst else "normal",
                                self.pacer.active_interval_s,
                                queue.total_size,
                            )
                        waited = 0.0
                        if self.pacer.last_send_monotonic > 0.0:
                            target_gap = self.pacer.next_target_interval()
                            elapsed = time.monotonic() - self.pacer.last_send_monotonic
                            need = target_gap - elapsed
                            if need > 0.0:
                                waited = need
                                await asyncio.sleep(need)

                        sent_item: QueuedSend | None = None
                        while True:
                            now = time.monotonic()
                            cand = queue.pop_nowait(now)
                            if cand is None:
                                break
                            if now > cand.deadline_at:
                                await _fail_expired_items([cand], "expired in queue")
                                continue
                            sent_item = cand
                            break

                        if sent_item is None:
                            continue

                        batch_items: list[QueuedSend] = [sent_item]
                        payload_to_send: str | bytes = sent_item.raw
                        internal_echo: str | None = None

                        if cfg.coalesce.enabled and sent_item.priority == PRIO_LOW:
                            first_ext = extract_mergeable_segments(
                                sent_item.action,
                                sent_item.params,
                                sent_item.priority,
                                self.sender_cache,
                                is_binary_raw=sent_item.is_binary,
                            )
                            if first_ext is not None:
                                gid, first_segs, first_chars = first_ext
                                now_merge = time.monotonic()
                                extras, expired_extras = queue.pop_same_target_low_extra(
                                    sent_item.target_key,
                                    first_chars,
                                    cfg.coalesce,
                                    self.sender_cache,
                                    now_merge,
                                )
                                if expired_extras:
                                    await _fail_expired_items(
                                        expired_extras, "expired during coalesce scan"
                                    )

                                if extras:
                                    batch_items = [sent_item] + [x for x, _ in extras]
                                    batch_segs = [first_segs] + [segs for _, segs in extras]
                                    orig_echos = [it.echo for it in batch_items if it.has_echo]
                                    internal_echo = f"{MERGE_ECHO_PREFIX}{uuid.uuid4().hex}"
                                    payload_to_send = build_merged_group_send_frame(
                                        gid,
                                        batch_segs,
                                        cfg.coalesce.separator,
                                        internal_echo,
                                    )
                                    _prune_stale_pending_merges(now_merge)
                                    pending_merges[internal_echo] = (orig_echos, now_merge)

                        # 关键修复（P1-1）：按整批最早截止时间约束写锁等待并在持锁写帧前二次核对！
                        batch_deadline = min(it.deadline_at for it in batch_items)
                        try:
                            was_sent = await safe_ws_send_before_deadline(
                                downstream_ws, down_write_lock, payload_to_send, batch_deadline
                            )
                        except Exception:
                            if internal_echo is not None:
                                pending_merges.pop(internal_echo, None)
                            raise

                        if not was_sent:
                            if internal_echo is not None:
                                pending_merges.pop(internal_echo, None)
                            await _fail_expired_items(
                                batch_items, "expired waiting for downstream write lock"
                            )
                            if self.pacer.update_gear(queue.total_size):
                                LOG.info(
                                    "[%s] gear_switch -> %s (interval=%.2fs, qdepth=%d)",
                                    cfg.name,
                                    "burst" if self.pacer.in_burst else "normal",
                                    self.pacer.active_interval_s,
                                    queue.total_size,
                                )
                            continue

                        merged_count = len(batch_items)
                        self.pacer.last_send_monotonic = time.monotonic()
                        if self.pacer.update_gear(queue.total_size):
                            LOG.info(
                                "[%s] gear_switch -> %s (interval=%.2fs, qdepth=%d)",
                                cfg.name,
                                "burst" if self.pacer.in_burst else "normal",
                                self.pacer.active_interval_s,
                                queue.total_size,
                            )
                        self.stats.sent_throttled += 1
                        if sent_item.priority == PRIO_HIGH:
                            self.stats.sent_high += 1
                        elif sent_item.priority == PRIO_NORMAL:
                            self.stats.sent_normal += 1
                        else:
                            self.stats.sent_low += merged_count
                        if merged_count > 1:
                            self.stats.merged_batches += 1
                            self.stats.merged_saved_sends += merged_count - 1
                            LOG.info(
                                "[%s] sent_merged prio=LOW target=%s count=%d waited_ms=%d qdepth=%d",
                                cfg.name,
                                sent_item.target_key,
                                merged_count,
                                int(waited * 1000),
                                queue.total_size,
                            )
                        elif waited > 0.01 or queue.total_size > 0:
                            LOG.info(
                                "[%s] sent prio=%s action=%s target=%s waited_ms=%d qdepth=%d",
                                cfg.name,
                                PRIO_NAMES[sent_item.priority],
                                sent_item.action,
                                sent_item.target_key,
                                int(waited * 1000),
                                queue.total_size,
                            )

            async def watch_abort() -> str:
                await session.abort_event.wait()
                return "preempted"

            tasks = [
                asyncio.create_task(down_to_up(), name=f"{cfg.name}:down_to_up"),
                asyncio.create_task(up_to_down(), name=f"{cfg.name}:up_to_down"),
                asyncio.create_task(direct_down_writer(), name=f"{cfg.name}:direct_down"),
                asyncio.create_task(up_reply_writer(), name=f"{cfg.name}:up_reply"),
                asyncio.create_task(queue_consumer(), name=f"{cfg.name}:consumer"),
                asyncio.create_task(watch_abort(), name=f"{cfg.name}:abort"),
            ]
            done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)

            reason = "unknown"
            for t in done:
                exc = t.exception()
                if exc is None:
                    reason = str(t.result())
                elif isinstance(exc, ConnectionClosed):
                    code = exc.rcvd.code if exc.rcvd else None
                    reason = f"{t.get_name()} closed(code={code})"
                else:
                    reason = f"{t.get_name()} err({type(exc).__name__}: {exc})"

            for t in pending:
                t.cancel()
            await asyncio.gather(*pending, return_exceptions=True)

            LOG.info("[%s] session ended reason=%s", cfg.name, reason)
        finally:
            pending_merges.clear()
            completed_merges.clear()
            dropped = queue.clear_all()
            if dropped:
                self.stats.dropped_disconnect += len(dropped)
                LOG.warning(
                    "[%s] discarded %d queued message(s) on disconnect",
                    cfg.name,
                    len(dropped),
                )

            close_tasks = []
            if upstream_ws is not None:
                close_tasks.append(upstream_ws.close())
            close_tasks.append(downstream_ws.close())
            await asyncio.gather(*close_tasks, return_exceptions=True)

            if self._active_session is session:
                self.stats.connected = False
                self._active_session = None
                self._current_queue = None
                self.pacer.update_gear(0)
            session.done.set()


class ProxyApp:
    """多通道代理容器，附带零成本 HTTP /healthz 健康检查。"""

    def __init__(self, channels: list[ChannelConfig]) -> None:
        if not channels:
            raise ValueError("at least one channel must be configured")
        self.runtimes = [ChannelRuntime(c) for c in channels]
        self._servers: list[Any] = []

    def health_payload(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "channels": [rt.snapshot() for rt in self.runtimes],
        }

    def _make_process_request(self):
        async def process_request(_conn: ServerConnection, request: Request) -> Response | None:
            if request.path.split("?", 1)[0] == "/healthz":
                body = json.dumps(self.health_payload(), ensure_ascii=False).encode("utf-8")
                return Response(
                    200,
                    "OK",
                    Headers({"Content-Type": "application/json; charset=utf-8"}),
                    body,
                )
            return None

        return process_request

    async def start(self) -> None:
        proc = self._make_process_request()
        for rt in self.runtimes:
            cfg = rt.config
            srv = await ws_serve(
                rt.handle_downstream,
                cfg.listen_host,
                cfg.listen_port,
                compression=None,
                max_size=None,
                max_queue=64,
                ping_interval=cfg.downstream_ping_interval_s,
                ping_timeout=cfg.downstream_ping_timeout_s,
                process_request=proc,
            )
            self._servers.append(srv)
            LOG.info(
                "[%s] listening on ws://%s:%d -> %s (interval=%.2fs+-%.2fs, max_q=%d, max_age=%.1fs, prio=%s, coalesce=%s)",
                cfg.name,
                cfg.listen_host,
                cfg.listen_port,
                sanitize_url(cfg.upstream_url),
                cfg.base_interval_s,
                cfg.jitter_s,
                cfg.max_queue_size,
                cfg.max_age_s,
                cfg.priority.enabled,
                cfg.coalesce.enabled,
            )

    async def close(self) -> None:
        for rt in self.runtimes:
            if rt._active_session is not None:
                rt._active_session.trigger_abort()
        for srv in self._servers:
            srv.close()
        await asyncio.gather(*(srv.wait_closed() for srv in self._servers), return_exceptions=True)
        self._servers.clear()


def _parse_priority_rules(raw: Any) -> PriorityRules:
    if not isinstance(raw, dict):
        return PriorityRules()
    hk = raw.get("high_keywords")
    lk = raw.get("low_keywords")
    lr = raw.get("low_regexes")
    return PriorityRules(
        enabled=bool(raw.get("enabled", True)),
        high_if_has_image=bool(raw.get("high_if_has_image", True)),
        high_keywords=DEFAULT_HIGH_KEYWORDS if hk is None else tuple(str(x) for x in hk),
        low_keywords=DEFAULT_LOW_KEYWORDS if lk is None else tuple(str(x) for x in lk),
        low_regexes=DEFAULT_LOW_REGEXES if lr is None else tuple(str(x) for x in lr),
        aging_promote_s=float(raw.get("aging_promote_s", 12.0)),
    )


def _parse_coalesce_rules(raw: Any) -> CoalesceRules:
    if not isinstance(raw, dict):
        return CoalesceRules()
    sep = raw.get("separator")
    return CoalesceRules(
        enabled=bool(raw.get("enabled", False)),
        max_merge_count=int(raw.get("max_merge_count", 4)),
        max_merge_chars=int(raw.get("max_merge_chars", 1500)),
        separator="\n────────\n" if sep is None else str(sep),
        sender_cache_size=int(raw.get("sender_cache_size", 2000)),
    )


def load_config(path: str | Path) -> list[ChannelConfig]:
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    raw_channels = data.get("channels") if isinstance(data, dict) else None
    if not isinstance(raw_channels, list) or not raw_channels:
        raise ValueError("config must contain a non-empty 'channels' list")
    channels: list[ChannelConfig] = []
    for item in raw_channels:
        ch_name = str(item["name"])
        up_url = str(item["upstream_url"])
        validate_upstream_ws_url(ch_name, up_url)
        channels.append(
            ChannelConfig(
                name=ch_name,
                listen_host=str(item.get("listen_host", "0.0.0.0")),
                listen_port=int(item["listen_port"]),
                upstream_url=up_url,
                base_interval_s=float(item.get("base_interval_s", 2.0)),
                burst_interval_s=(
                    None
                    if item.get("burst_interval_s") is None
                    else float(item["burst_interval_s"])
                ),
                burst_enter_queue=int(item.get("burst_enter_queue", 4)),
                burst_exit_queue=int(item.get("burst_exit_queue", 1)),
                jitter_s=float(item.get("jitter_s", 0.3)),
                max_queue_size=int(item.get("max_queue_size", 12)),
                max_est_wait_s=float(item.get("max_est_wait_s", 20.0)),
                max_age_s=float(item.get("max_age_s", 22.0)),
                timeout_reserve_s=float(item.get("timeout_reserve_s", 0.5)),
                upstream_open_timeout_s=float(item.get("upstream_open_timeout_s", 8.0)),
                upstream_close_timeout_s=float(item.get("upstream_close_timeout_s", 5.0)),
                upstream_ping_interval_s=(
                    None
                    if item.get("upstream_ping_interval_s", 20.0) is None
                    else float(item.get("upstream_ping_interval_s", 20.0))
                ),
                upstream_ping_timeout_s=(
                    None
                    if item.get("upstream_ping_timeout_s", 20.0) is None
                    else float(item.get("upstream_ping_timeout_s", 20.0))
                ),
                downstream_ping_interval_s=(
                    None
                    if item.get("downstream_ping_interval_s", 20.0) is None
                    else float(item.get("downstream_ping_interval_s", 20.0))
                ),
                downstream_ping_timeout_s=(
                    None
                    if item.get("downstream_ping_timeout_s", 30.0) is None
                    else float(item.get("downstream_ping_timeout_s", 30.0))
                ),
                priority=_parse_priority_rules(item.get("priority")),
                coalesce=_parse_coalesce_rules(item.get("coalesce")),
            )
        )
    return channels


async def run_forever(config_path: str) -> None:
    channels = load_config(config_path)
    app = ProxyApp(channels)
    await app.start()

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    try:
        await stop_event.wait()
    finally:
        LOG.info("shutting down ob11-rate-proxy...")
        await app.close()


def main() -> None:
    cfg_path = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("PROXY_CONFIG", "/app/config.json")
    try:
        asyncio.run(run_forever(cfg_path))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
