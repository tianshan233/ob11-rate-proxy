#!/usr/bin/env python3
"""OneBot v11 反向 WebSocket 防封发消息节流代理（ob11-rate-proxy）。

特性：
- 仅拦截上游（NoneBot）→ 下游（SnowLuma/NapCat）的发送类 Action，其他控制类 API（如 delete_msg）与全部下行事件 0 延迟直通；
- 三级业务优先级（HIGH 二维码 > NORMAL 常规/报错 > LOW 成功回执）+ 同优先级按群 Round-Robin 公平轮询 + 交替防饥饿临期提权 + 满队列高优抢占低优；
- 同群安全合批发送（Coalescing）：同一群队列内积压多条可安全合并的 LOW 纯文本/回执消息时，自动将 reply 借助入站缓存无损转为 @发送者 并合并为 1 条发出，收到回包后按原 echo 扇出回传；绝不合并 HIGH 二维码、NORMAL 告警/前置提示或带图/可撤回消息；
- 双门槛防过期 + 合成标准 OneBot v11 失败 echo 回包，防止 NoneBot 30s 超时遗留僵尸二维码；
- 单活会话抢占（含慢握手中断）+ 通道级持久化带锁限速器，断连即丢弃残留未发队列；
- 双向写锁、禁用 WS 压缩、无帧大小上限、内建 /healthz 健康检查。
"""

from __future__ import annotations

import asyncio
import collections
import dataclasses
import json
import logging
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

MERGEABLE_GROUP_ACTIONS: frozenset[str] = frozenset({"send_group_msg", "send_msg"})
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
    enabled: bool = True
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
) -> tuple[Any, list[dict[str, Any]], int] | None:
    """判定该消息是否允许参与同群合批。

    安全铁律：
    - 仅允许 PRIO_LOW 群聊消息（send_group_msg 或 send_msg(group)），绝不碰 HIGH 二维码或 NORMAL 报错/前置提示；
    - 仅允许纯 text / at / reply 段且 auto_escape 为假；含 image/video/file/CQ 码字符串一律不合批；
    - 若带 reply 段，必须能在 sender_cache 中查到同群原发送者以无损转为 @user_id，查不到则不合批（防丢失回复对象）。
    返回 (group_id, normalized_segments, text_char_len) 或 None。
    """
    if priority != PRIO_LOW:
        return None
    norm_act = normalize_action(action)
    if norm_act not in MERGEABLE_GROUP_ACTIONS or not isinstance(params, dict):
        return None
    if norm_act == "send_msg":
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
        raw_segs = [{"type": "text", "data": {"text": msg}}]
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

    # 转换 reply 段为 @原发送者（避免单条 QQ 消息多个 reply 报错或指错人）
    out_segs: list[dict[str, Any]] = []
    char_len = 0
    existing_at_qqs: set[str] = set()
    for seg in raw_segs:
        if seg.get("type") == "at":
            data = seg.get("data")
            if isinstance(data, dict) and data.get("qq") is not None:
                existing_at_qqs.add(str(data["qq"]))

    for seg in raw_segs:
        stype = seg.get("type")
        data = seg.get("data") if isinstance(seg.get("data"), dict) else {}
        if stype == "reply":
            reply_id = data.get("id")
            sender_uid = sender_cache.lookup_user(reply_id, gid)
            if sender_uid is None:
                # 查不到原发送者时不强行剥离 reply，保留单条原样发送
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


def make_overload_echo_payload(echo: Any, reason: str) -> str:
    return json.dumps(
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
        if self.priority.aging_promote_s <= 0:
            raise ValueError(f"{self.name}: priority.aging_promote_s must be > 0")
        self.priority.compile_regexes()
        self.coalesce.validate(self.name)


@dataclasses.dataclass
class QueuedSend:
    raw: str
    action: str
    params: Any
    target_key: str
    priority: int
    has_echo: bool
    echo: Any
    enqueued_at: float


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

        # 2. 交替防饥饿：上一条不是低优临期提权时，最多放行 1 条临期 NORMAL/LOW，杜绝整批低优堵死 HIGH 二维码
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
        max_age_s: float,
    ) -> tuple[list[tuple[QueuedSend, list[dict[str, Any]]]], list[QueuedSend]]:
        """严格按同群 FIFO 顺序，从 LOW 层提取同群后续可安全合批的条目；遇到不可合批条目立即停止以保序。

        返回 (accepted_list, expired_list)。
        """
        tier = self._tiers[PRIO_LOW]
        accepted: list[tuple[QueuedSend, list[dict[str, Any]]]] = []
        expired: list[QueuedSend] = []
        running_chars = first_char_len
        sep_len = len(coalesce.separator)

        while len(accepted) + 1 < coalesce.max_merge_count:
            head = tier.peek_bucket_head(target_key)
            if head is None:
                break
            if now - head.enqueued_at > max_age_s:
                popped = tier.pop_bucket_head(target_key)
                if popped is not None:
                    expired.append(popped)
                continue
            extracted = extract_mergeable_segments(
                head.action, head.params, head.priority, sender_cache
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


async def safe_ws_send(ws: Any, lock: asyncio.Lock, payload: str | bytes) -> None:
    async with lock:
        await ws.send(payload)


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
        self._active_session: ActiveSession | None = None
        self._current_queue: PriorityFairSendQueue | None = None

    def snapshot(self) -> dict[str, Any]:
        return {
            "name": self.config.name,
            "listen": f"{self.config.listen_host}:{self.config.listen_port}",
            "upstream_url": self.config.upstream_url,
            "base_interval_s": self.config.base_interval_s,
            "burst_interval_s": self.config.burst_interval_s,
            "active_interval_s": self.pacer.active_interval_s,
            "current_gear": "burst" if self.pacer.in_burst else "normal",
            "jitter_s": self.config.jitter_s,
            "connected": self.stats.connected,
            "last_self_id": self.stats.last_self_id,
            "queue_depth": self._current_queue.total_size if self._current_queue else 0,
            "queue_tiers": self._current_queue.tier_sizes() if self._current_queue else {"high": 0, "normal": 0, "low": 0},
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

        # 单活会话抢占：若旧会话仍在（或半开/慢握手中），先干净中止并等待收尾再连上游
        async with self._session_lock:
            prev = self._active_session
            if prev is not None and not prev.done.is_set():
                LOG.warning(
                    "[%s] preempting previous active session (self_id=%s)",
                    cfg.name,
                    self_id or "unknown",
                )
                prev.trigger_abort()
                try:
                    await asyncio.wait_for(prev.done.wait(), timeout=2.0)
                except asyncio.TimeoutError:
                    LOG.warning("[%s] previous session teardown timed out after 2s", cfg.name)
            self._active_session = session
            self._current_queue = queue
            self.stats.sessions_total += 1
            if self_id:
                self.stats.last_self_id = self_id

        upstream_ws: ClientConnection | None = None
        down_write_lock = asyncio.Lock()
        up_write_lock = asyncio.Lock()
        # 登记本次会话中已发出的合并消息：internal_echo -> (orig_echos_list, created_monotonic)
        pending_merges: dict[str, tuple[list[Any], float]] = {}

        try:
            if session.abort_event.is_set():
                return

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

            async def _open_upstream() -> ClientConnection:
                return await ws_connect(upstream_uri, **connect_kwargs)

            connect_task = asyncio.create_task(
                _open_upstream(),
                name=f"{cfg.name}:connect",
            )
            abort_task = asyncio.create_task(
                session.abort_event.wait(),
                name=f"{cfg.name}:connect_abort",
            )
            done_conn, _ = await asyncio.wait(
                [connect_task, abort_task],
                return_when=asyncio.FIRST_COMPLETED,
            )

            if abort_task in done_conn or session.abort_event.is_set():
                if not connect_task.done():
                    connect_task.cancel()
                    await asyncio.gather(connect_task, return_exceptions=True)
                else:
                    if not connect_task.cancelled() and connect_task.exception() is None:
                        upstream_ws = connect_task.result()
                LOG.info("[%s] aborted during upstream handshake", cfg.name)
                return

            abort_task.cancel()
            await asyncio.gather(abort_task, return_exceptions=True)

            try:
                upstream_ws = connect_task.result()
            except InvalidStatus as exc:
                status_code = getattr(getattr(exc, "response", None), "status_code", 0)
                close_code = 1008 if status_code in (401, 403) else 1014
                LOG.warning(
                    "[%s] upstream rejected handshake status=%s -> closing downstream code=%d",
                    cfg.name,
                    status_code,
                    close_code,
                )
                await downstream_ws.close(code=close_code, reason=f"upstream HTTP {status_code}")
                return
            except Exception as exc:
                LOG.warning(
                    "[%s] upstream connect failed (%s: %s) -> closing downstream code=1014",
                    cfg.name,
                    type(exc).__name__,
                    exc,
                )
                await downstream_ws.close(code=1014, reason="upstream unreachable")
                return

            if session.abort_event.is_set():
                LOG.info("[%s] aborted immediately after upstream connect", cfg.name)
                return

            session.upstream_ws = upstream_ws
            self.stats.connected = True
            LOG.info(
                "[%s] paired WS established self_id=%s upstream=%s interval=%.2fs+-%.2fs coalesce=%s",
                cfg.name,
                self_id or "unknown",
                upstream_uri,
                cfg.base_interval_s,
                cfg.jitter_s,
                cfg.coalesce.enabled,
            )

            async def down_to_up() -> str:
                # 下游（SnowLuma）→ 上游（NoneBot）：仅快速预筛两类帧（合批回包扇出 & 入站群消息发送者缓存），其余零解析直通
                async for raw in downstream_ws:
                    if isinstance(raw, str):
                        if MERGE_ECHO_PREFIX in raw:
                            try:
                                resp_obj = json.loads(raw)
                            except (UnicodeDecodeError, json.JSONDecodeError):
                                resp_obj = None
                            if isinstance(resp_obj, dict):
                                r_echo = resp_obj.get("echo")
                                if isinstance(r_echo, str) and r_echo.startswith(MERGE_ECHO_PREFIX):
                                    entry = pending_merges.pop(r_echo, None)
                                    if entry is None:
                                        LOG.warning(
                                            "[%s] swallowed late/unknown internal merge echo=%s",
                                            cfg.name,
                                            r_echo,
                                        )
                                        continue
                                    orig_echos, _ = entry
                                    for orig in orig_echos:
                                        fan_obj = dict(resp_obj)
                                        fan_obj["echo"] = orig
                                        await safe_ws_send(
                                            upstream_ws,
                                            up_write_lock,
                                            json.dumps(fan_obj, ensure_ascii=False),
                                        )
                                        self.stats.events_upstream += 1
                                    continue

                        if cfg.coalesce.enabled and '"group"' in raw and '"message_id"' in raw:
                            try:
                                ev = json.loads(raw)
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
                            except (UnicodeDecodeError, json.JSONDecodeError):
                                pass

                    await safe_ws_send(upstream_ws, up_write_lock, raw)
                    self.stats.events_upstream += 1
                return "downstream_eof"

            async def up_to_down() -> str:
                async for raw in upstream_ws:
                    if not isinstance(raw, str):
                        await safe_ws_send(downstream_ws, down_write_lock, raw)
                        self.stats.forwarded_direct += 1
                        continue

                    try:
                        parsed = json.loads(raw)
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        await safe_ws_send(downstream_ws, down_write_lock, raw)
                        self.stats.forwarded_direct += 1
                        continue

                    if not isinstance(parsed, dict) or not is_send_action(parsed.get("action")):
                        await safe_ws_send(downstream_ws, down_write_lock, raw)
                        self.stats.forwarded_direct += 1
                        continue

                    action = str(parsed["action"])
                    params = parsed.get("params")
                    target_key = extract_target_key(params)
                    prio = self.classifier.classify(params)
                    has_echo = "echo" in parsed and parsed["echo"] is not None
                    echo_val = parsed.get("echo")
                    now = time.monotonic()

                    # P0-1 入队准入：只读预判入队后的生效档位（不提前污染 in_burst 状态），避免低优积压误拒高优二维码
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
                    if est_wait > cfg.max_est_wait_s:
                        self.stats.dropped_overload += 1
                        LOG.warning(
                            "[%s] drop_overload prio=%s action=%s target=%s echo=%s ahead=%d est_wait=%.2fs",
                            cfg.name,
                            PRIO_NAMES[prio],
                            action,
                            target_key,
                            echo_val,
                            ahead,
                            est_wait,
                        )
                        if has_echo:
                            err_frame = make_overload_echo_payload(echo_val, "queue overloaded")
                            await safe_ws_send(upstream_ws, up_write_lock, err_frame)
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
                                err_frame = make_overload_echo_payload(echo_val, "queue full")
                                await safe_ws_send(upstream_ws, up_write_lock, err_frame)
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
                                evicted.echo, "evicted by higher priority message"
                            )
                            await safe_ws_send(upstream_ws, up_write_lock, err_frame)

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

            async def queue_consumer() -> str:
                while True:
                    # 先等队列非空（不立即 pop），让高优消息在冷却等待期间仍可插队/抢占
                    await queue.wait_non_empty()

                    # P0-3 通道级带锁节流：先按队列深度评估档位并等待冷却窗口，临发前最后一刻再挑出全局最高优未过期消息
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
                            age = now - cand.enqueued_at
                            if age > cfg.max_age_s:
                                self.stats.dropped_expired += 1
                                LOG.warning(
                                    "[%s] drop_expired prio=%s action=%s target=%s echo=%s age_ms=%d qdepth=%d",
                                    cfg.name,
                                    PRIO_NAMES[cand.priority],
                                    cand.action,
                                    cand.target_key,
                                    cand.echo,
                                    int(age * 1000),
                                    queue.total_size,
                                )
                                if cand.has_echo:
                                    err_frame = make_overload_echo_payload(
                                        cand.echo, "expired in queue"
                                    )
                                    await safe_ws_send(upstream_ws, up_write_lock, err_frame)
                                continue
                            sent_item = cand
                            break

                        if sent_item is None:
                            continue

                        # 同群低优安全合批检查：仅针对 PRIO_LOW 群聊安全文本/at/可解析 reply
                        payload_to_send = sent_item.raw
                        merged_count = 1
                        internal_echo: str | None = None

                        if cfg.coalesce.enabled and sent_item.priority == PRIO_LOW:
                            first_ext = extract_mergeable_segments(
                                sent_item.action,
                                sent_item.params,
                                sent_item.priority,
                                self.sender_cache,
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
                                    cfg.max_age_s,
                                )
                                for exp in expired_extras:
                                    self.stats.dropped_expired += 1
                                    LOG.warning(
                                        "[%s] drop_expired_merge_scan prio=LOW target=%s echo=%s",
                                        cfg.name,
                                        exp.target_key,
                                        exp.echo,
                                    )
                                    if exp.has_echo:
                                        err_frame = make_overload_echo_payload(
                                            exp.echo, "expired in queue"
                                        )
                                        await safe_ws_send(upstream_ws, up_write_lock, err_frame)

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
                                    merged_count = len(batch_items)
                                    _prune_stale_pending_merges(now_merge)
                                    # 必须在发送前注册 pending_merges，防 SnowLuma 毫秒级回包 TOCTOU
                                    pending_merges[internal_echo] = (orig_echos, now_merge)

                        try:
                            await safe_ws_send(downstream_ws, down_write_lock, payload_to_send)
                        except Exception:
                            if internal_echo is not None:
                                pending_merges.pop(internal_echo, None)
                            raise

                        # 仅在发送成功后更新时间戳，并按剩余队列深度回落档位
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
            dropped = queue.clear_all()
            self.pacer.update_gear(0)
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
                cfg.upstream_url,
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
        enabled=bool(raw.get("enabled", True)),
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
        channels.append(
            ChannelConfig(
                name=str(item["name"]),
                listen_host=str(item.get("listen_host", "0.0.0.0")),
                listen_port=int(item["listen_port"]),
                upstream_url=str(item["upstream_url"]),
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
