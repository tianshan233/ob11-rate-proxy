#!/usr/bin/env python3
"""ob11-rate-proxy 全面单元测试与集成压测套件（覆盖全部 P1/P2/P3 审查与回归不变量）。"""

from __future__ import annotations

import asyncio
import io
import json
import logging
import socket
import tempfile
import time
import unittest
import urllib.request
from pathlib import Path
from typing import Any

from websockets.asyncio.client import connect as ws_connect
from websockets.asyncio.server import ServerConnection, serve as ws_serve
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosed
from websockets.http11 import Request, Response

import proxy as proxy_mod
from proxy import (
    PRIO_HIGH,
    PRIO_LOW,
    PRIO_NORMAL,
    ChannelConfig,
    ChannelPacer,
    CoalesceRules,
    MessageClassifier,
    MessageSenderCache,
    PriorityFairSendQueue,
    PriorityRules,
    ProxyApp,
    QueuedSend,
    build_upstream_uri,
    extract_forward_headers,
    extract_mergeable_segments,
    extract_request_timeout,
    is_send_action,
    load_config,
    normalize_action,
    sanitize_url,
    unescape_cq_text,
)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def make_queued(
    raw: str,
    target_key: str,
    priority: int,
    enqueued_at: float,
    *,
    action: str = "send_group_msg",
    params: Any = None,
    has_echo: bool = False,
    echo: Any = None,
    deadline_offset: float = 22.0,
) -> QueuedSend:
    return QueuedSend(
        raw=raw,
        action=action,
        params=params,
        target_key=target_key,
        priority=priority,
        has_echo=has_echo,
        echo=echo,
        enqueued_at=enqueued_at,
        deadline_at=enqueued_at + deadline_offset,
    )


class UnitHelperTests(unittest.TestCase):
    def test_action_normalization(self) -> None:
        self.assertEqual(normalize_action("send_group_msg_async"), "send_group_msg")
        self.assertEqual(normalize_action("send_msg_rate_limited"), "send_msg")
        self.assertEqual(normalize_action("send_group_msg_async_rate_limited"), "send_group_msg")
        self.assertTrue(is_send_action("send_group_msg"))
        self.assertTrue(is_send_action("send_private_msg_async"))
        self.assertTrue(is_send_action("send_group_forward_msg"))
        self.assertTrue(is_send_action("group_poke"))
        self.assertFalse(is_send_action("delete_msg"))
        self.assertFalse(is_send_action("get_group_member_info"))
        self.assertFalse(is_send_action(None))
        self.assertFalse(is_send_action(123))

    def test_build_upstream_uri_and_sanitize_url(self) -> None:
        self.assertEqual(
            build_upstream_uri("ws://198.51.100.10:5555/onebot/v11/ws", "/onebot/v11/ws"),
            "ws://198.51.100.10:5555/onebot/v11/ws",
        )
        self.assertEqual(
            build_upstream_uri("ws://198.51.100.10:5555/onebot/v11/ws", "/?access_token=abc"),
            "ws://198.51.100.10:5555/onebot/v11/ws?access_token=abc",
        )
        self.assertEqual(
            build_upstream_uri("ws://198.51.100.10:5555", "/onebot/v11/ws?k=1"),
            "ws://198.51.100.10:5555/onebot/v11/ws?k=1",
        )
        # P2-5: URL 脱敏必须移除 userinfo、query、fragment、敏感路径
        self.assertEqual(
            sanitize_url("wss://user:pass@bot.example.com:8443/secret/path?access_token=tok#frag"),
            "wss://bot.example.com:8443",
        )
        self.assertEqual(
            sanitize_url("ws://127.0.0.1:5555/ws?label=mock_marker"),
            "ws://127.0.0.1:5555",
        )

    def test_unescape_cq_text_and_timeout_extraction(self) -> None:
        # P3-9: 精确还原 OneBot 字符串转义，且不二次反转义 &amp;#91;
        self.assertEqual(unescape_cq_text("退款成功 &#91;A&amp;B&#93;&#44;ok"), "退款成功 [A&B],ok")
        self.assertEqual(unescape_cq_text("&amp;#91;"), "&#91;")

        # P1-3: 提取 params._timeout 与顶层 _timeout，忽略非法值
        self.assertEqual(extract_request_timeout({"params": {"_timeout": 0.05}}), 0.05)
        self.assertEqual(extract_request_timeout({"_timeout": "2.5", "params": {}}), 2.5)
        self.assertIsNone(extract_request_timeout({"params": {"_timeout": -1}}))
        self.assertIsNone(extract_request_timeout({"params": {"_timeout": True}}))

    def test_header_whitelist_strips_hop_by_hop(self) -> None:
        h = Headers(
            {
                "Host": "proxy:15555",
                "Upgrade": "websocket",
                "Connection": "Upgrade",
                "Sec-WebSocket-Key": "secret",
                "X-Self-ID": "100000001",
                "x-client-role": "Universal",
                "Authorization": "Bearer tok123",
                "User-Agent": "SnowLuma/2.5",
                "Sec-WebSocket-Protocol": "onebot-v11",
            }
        )
        fwd, ua, sub = extract_forward_headers(h)
        keys_lower = {k.lower() for k in fwd}
        self.assertEqual(keys_lower, {"x-self-id", "x-client-role", "authorization"})
        self.assertEqual(ua, "SnowLuma/2.5")
        self.assertEqual(sub, ["onebot-v11"])

    def test_coinbot_business_priority_classification(self) -> None:
        clf = MessageClassifier(PriorityRules())
        self.assertEqual(
            clf.classify(
                {
                    "group_id": 1,
                    "message": [
                        {"type": "text", "data": {"text": "10*0.5=5.0\n有效期为300秒，超时请勿继续。\n"}},
                        {"type": "image", "data": {"file": "base64://abc"}},
                    ],
                }
            ),
            PRIO_HIGH,
        )
        self.assertEqual(
            clf.classify(
                {
                    "group_id": 1,
                    "message": "取前剩余100b，下面是20b二维码\n二维码有效期120秒[CQ:image,file=base64://xyz]",
                }
            ),
            PRIO_HIGH,
        )
        self.assertEqual(
            clf.classify(
                {
                    "group_id": 1,
                    "message": [
                        {"type": "text", "data": {"text": "请使用v/z扫描，点击【复制】后将【文字】发送至群内。"}},
                        {"type": "image", "data": {"file": "base64://wx"}},
                    ],
                }
            ),
            PRIO_HIGH,
        )

        for low_text in [
            "投币成功！本次投1局消耗4b\n本次投币后你还有：96b",
            "+10.0y，余35.5y",
            "10.0y = +20b (0.5/b)，余120b",
            " 检测到您已成功取 20 币！\n当前余币：80 币",
            "25.50 成功",
            "已给 200000002 添加了 500 点，他现在余 844 点。",
            "已为您提交投币，如需关闭请发送：解除绑定",
            "已超时，请重新获取。",
        ]:
            self.assertEqual(
                clf.classify({"group_id": 1, "message": [{"type": "text", "data": {"text": low_text}}]}),
                PRIO_LOW,
                f"Expected LOW for: {low_text}",
            )

        for normal_text in [
            "投后币数未发生变化，请管理员确认是否投币成功并手动处理操作。",
            "订单查询失败，请勿继续支付：系统繁忙",
            "商户余额为5元，不足10元不可以提现。",
            "收到取20币请求，正在尝试获取取币二维码，大概需要15秒",
            "扣费失败，余额不足，请充值",
            "无法投币，余币不足",
            "提现失败，余额不足",
            "已给管理员发送告警，请等待处理",
            "已给用户退款失败，请手动核查",
        ]:
            self.assertEqual(
                clf.classify({"group_id": 1, "message": [{"type": "text", "data": {"text": normal_text}}]}),
                PRIO_NORMAL,
                f"Expected NORMAL for: {normal_text}",
            )


class PriorityFairQueueUnitTests(unittest.IsolatedAsyncioTestCase):
    async def test_priority_order_and_intra_tier_round_robin(self) -> None:
        q = PriorityFairSendQueue(aging_promote_s=60.0)
        now = time.monotonic()
        for raw, tgt, prio in [
            ("L_A1", "group:1", PRIO_LOW),
            ("L_A2", "group:1", PRIO_LOW),
            ("L_B1", "group:2", PRIO_LOW),
            ("N_A1", "group:1", PRIO_NORMAL),
            ("H_C1", "group:3", PRIO_HIGH),
            ("H_D1", "group:4", PRIO_HIGH),
            ("H_C2", "group:3", PRIO_HIGH),
        ]:
            q.put_nowait(make_queued(raw, tgt, prio, now))

        out = [(await q.get()).raw for _ in range(7)]
        self.assertEqual(out, ["H_C1", "H_D1", "H_C2", "N_A1", "L_A1", "L_B1", "L_A2"])

    async def test_aging_prevents_low_priority_starvation(self) -> None:
        q = PriorityFairSendQueue(aging_promote_s=0.15)
        old_ts = time.monotonic() - 0.25
        fresh_ts = time.monotonic()
        q.put_nowait(make_queued("OLD_LOW", "group:1", PRIO_LOW, old_ts))
        q.put_nowait(make_queued("FRESH_HIGH", "group:2", PRIO_HIGH, fresh_ts))

        first = await q.get()
        second = await q.get()
        self.assertEqual([first.raw, second.raw], ["OLD_LOW", "FRESH_HIGH"])

    async def test_batch_aged_low_cannot_block_fresh_high_and_aged_high_wins(self) -> None:
        q = PriorityFairSendQueue(aging_promote_s=0.15)
        old_ts = time.monotonic() - 0.30
        fresh_ts = time.monotonic()
        for i in range(4):
            q.put_nowait(make_queued(f"AGED_L{i}", f"group:{i}", PRIO_LOW, old_ts + i * 0.001))
        q.put_nowait(make_queued("FRESH_H1", "group:10", PRIO_HIGH, fresh_ts))
        q.put_nowait(make_queued("FRESH_H2", "group:11", PRIO_HIGH, fresh_ts))

        out = [(await q.get()).raw for _ in range(6)]
        self.assertEqual(out, ["AGED_L0", "FRESH_H1", "AGED_L1", "FRESH_H2", "AGED_L2", "AGED_L3"])

        q2 = PriorityFairSendQueue(aging_promote_s=0.15)
        q2.put_nowait(make_queued("AGED_LOW", "group:1", PRIO_LOW, old_ts - 0.05))
        q2.put_nowait(make_queued("AGED_HIGH", "group:2", PRIO_HIGH, old_ts))
        self.assertEqual([(await q2.get()).raw, (await q2.get()).raw], ["AGED_HIGH", "AGED_LOW"])

    def test_coalesce_safety_guards_and_dual_gear_hysteresis(self) -> None:
        cache = MessageSenderCache(max_entries=32)
        cache.record(1001, 888, 123456)

        # 默认合批关闭（P1-2）
        self.assertFalse(CoalesceRules().enabled)

        # 可合批：同群 LOW + 缓存命中 reply -> 转为 @123456
        ext = extract_mergeable_segments(
            "send_group_msg",
            {
                "group_id": 888,
                "message": [
                    {"type": "reply", "data": {"id": "1001"}},
                    {"type": "text", "data": {"text": "投币成功！"}},
                ],
            },
            PRIO_LOW,
            cache,
        )
        self.assertIsNotNone(ext)
        assert ext is not None
        self.assertEqual(ext[0], 888)
        self.assertEqual(ext[1][0], {"type": "at", "data": {"qq": "123456"}})

        # P2-6: 带 _async / _rate_limited 后缀或未知扩展参数绝不合批
        self.assertIsNone(
            extract_mergeable_segments("send_group_msg_async", {"group_id": 888, "message": "退款成功"}, PRIO_LOW, cache)
        )
        self.assertIsNone(
            extract_mergeable_segments("send_group_msg_rate_limited", {"group_id": 888, "message": "退款成功"}, PRIO_LOW, cache)
        )
        self.assertIsNone(
            extract_mergeable_segments("send_group_msg", {"group_id": 888, "message": "退款成功", "extra_opt": 1}, PRIO_LOW, cache)
        )

        # P3-9: 字符串合批时还原 CQ 实体转义
        esc_ext = extract_mergeable_segments("send_group_msg", {"group_id": 888, "message": "退款成功 &#91;A&amp;B&#93;"}, PRIO_LOW, cache)
        self.assertIsNotNone(esc_ext)
        assert esc_ext is not None
        self.assertEqual(esc_ext[1][0]["data"]["text"], "退款成功 [A&B]")

        # 禁止合批：HIGH / NORMAL / 图片 / 未知 reply / 私聊 / 空 at.qq / 二进制帧
        self.assertIsNone(extract_mergeable_segments("send_group_msg", {"group_id": 888, "message": "二维码"}, PRIO_HIGH, cache))
        self.assertIsNone(extract_mergeable_segments("send_group_msg", {"group_id": 888, "message": "余额不足"}, PRIO_NORMAL, cache))
        self.assertIsNone(extract_mergeable_segments("send_private_msg", {"user_id": 123, "message": "投币成功！"}, PRIO_LOW, cache))
        self.assertIsNone(extract_mergeable_segments("send_group_msg", {"group_id": 888, "message": "退款成功"}, PRIO_LOW, cache, is_binary_raw=True))
        self.assertIsNone(
            extract_mergeable_segments(
                "send_group_msg",
                {"group_id": 888, "message": [{"type": "reply", "data": {"id": "9999"}}, {"type": "text", "data": {"text": "投币成功！"}}]},
                PRIO_LOW,
                cache,
            )
        )
        self.assertIsNone(
            extract_mergeable_segments(
                "send_group_msg",
                {"group_id": 888, "message": [{"type": "image", "data": {"file": "base64://x"}}, {"type": "text", "data": {"text": "投币成功！"}}]},
                PRIO_LOW,
                cache,
            )
        )
        self.assertIsNone(
            extract_mergeable_segments(
                "send_group_msg",
                {"group_id": 888, "message": [{"type": "at", "data": {"qq": ""}}, {"type": "text", "data": {"text": "投币成功！"}}]},
                PRIO_LOW,
                cache,
            )
        )

        # load_config 省略 burst_interval_s 且 base_interval_s=1.0 不得报错，且默认 coalesce.enabled=False
        with tempfile.TemporaryDirectory() as td:
            cfg_file = Path(td) / "cfg.json"
            cfg_file.write_text(
                json.dumps(
                    {
                        "channels": [
                            {
                                "name": "low-base",
                                "listen_port": 15599,
                                "upstream_url": "ws://127.0.0.1:5555/onebot/v11/ws",
                                "base_interval_s": 1.0,
                                "jitter_s": 0.1,
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            loaded = load_config(cfg_file)
            loaded[0].validate()
            self.assertIsNone(loaded[0].burst_interval_s)
            self.assertFalse(loaded[0].coalesce.enabled)

        # 双档滞回验证
        pacer = ChannelPacer(base_interval_s=2.0, jitter_s=0.3, burst_interval_s=1.5, burst_enter_queue=4, burst_exit_queue=1)
        pacer.update_gear(3)
        self.assertFalse(pacer.in_burst)
        self.assertTrue(pacer.update_gear(4))
        self.assertTrue(pacer.in_burst)
        pacer.update_gear(2)
        self.assertTrue(pacer.in_burst)
        self.assertTrue(pacer.update_gear(1))
        self.assertFalse(pacer.in_burst)


class ProxyIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._servers: list[Any] = []
        self._apps: list[ProxyApp] = []

    async def asyncTearDown(self) -> None:
        for app in self._apps:
            await app.close()
        for srv in self._servers:
            srv.close()
        await asyncio.gather(*(srv.wait_closed() for srv in self._servers), return_exceptions=True)

    async def _start_proxy(self, cfg: ChannelConfig) -> ProxyApp:
        app = ProxyApp([cfg])
        await app.start()
        self._apps.append(app)
        return app

    async def test_pacing_fairness_priority_bypass_and_large_frame(self) -> None:
        """验证：首条 0 延迟、高优二维码插队低优回执、delete_msg 0 延迟直通、2.5MB 大帧透传、非 JSON/二进制容错。"""
        up_port = free_port()
        px_port = free_port()
        up_connected = asyncio.Event()
        up_ws_holder: list[ServerConnection] = []
        up_received_headers: dict[str, str] = {}
        up_received_events: list[Any] = []

        async def mock_nonebot(ws: ServerConnection) -> None:
            up_ws_holder.append(ws)
            for k, v in ws.request.headers.raw_items():
                up_received_headers[k.lower()] = v
            up_connected.set()
            try:
                async for msg in ws:
                    up_received_events.append(msg)
            except ConnectionClosed:
                pass

        srv = await ws_serve(mock_nonebot, "127.0.0.1", up_port, compression=None, max_size=None)
        self._servers.append(srv)

        cfg = ChannelConfig(
            name="test-main",
            listen_host="127.0.0.1",
            listen_port=px_port,
            upstream_url=f"ws://127.0.0.1:{up_port}/onebot/v11/ws",
            base_interval_s=0.18,
            jitter_s=0.02,
            max_queue_size=12,
            max_est_wait_s=10.0,
            max_age_s=10.0,
            downstream_ping_interval_s=None,
            upstream_ping_interval_s=None,
        )
        await self._start_proxy(cfg)

        down_received: list[tuple[float, Any]] = []
        async with ws_connect(
            f"ws://127.0.0.1:{px_port}/onebot/v11/ws",
            additional_headers={"X-Self-ID": "100000001", "X-Client-Role": "Universal"},
            user_agent_header="SnowLuma-Test",
            compression=None,
            max_size=None,
            proxy=None,
        ) as down_ws:
            await asyncio.wait_for(up_connected.wait(), timeout=3.0)
            up_ws = up_ws_holder[0]
            self.assertEqual(up_received_headers.get("x-self-id"), "100000001")
            self.assertEqual(up_received_headers.get("x-client-role"), "Universal")
            self.assertEqual(up_received_headers.get("user-agent"), "SnowLuma-Test")

            async def reader() -> None:
                try:
                    async for m in down_ws:
                        down_received.append((time.monotonic(), m))
                except ConnectionClosed:
                    pass

            rtask = asyncio.create_task(reader())

            t0 = time.monotonic()
            big_b64 = "base64://" + ("A" * 2_500_000)
            await down_ws.send(json.dumps({"post_type": "meta_event", "meta_event_type": "heartbeat"}))

            await up_ws.send(
                json.dumps({"action": "send_group_msg", "params": {"group_id": 100, "message": "FIRST"}, "echo": "FIRST"})
            )
            await asyncio.sleep(0.02)

            burst = [
                json.dumps({"action": "send_group_msg", "params": {"group_id": 101, "message": "投币成功！本次投1局"}, "echo": "LOW1"}),
                json.dumps({"action": "send_group_msg", "params": {"group_id": 102, "message": "+10y，余50y"}, "echo": "LOW2"}),
                json.dumps({"action": "send_group_msg", "params": {"group_id": 103, "message": "查询余额：100b"}, "echo": "NORM1"}),
                json.dumps(
                    {
                        "action": "send_group_msg_async",
                        "params": {
                            "group_id": 104,
                            "message": [
                                {"type": "text", "data": {"text": "有效期为300秒，超时请勿继续。"}},
                                {"type": "image", "data": {"file": big_b64}},
                            ],
                        },
                        "echo": "QR_HIGH",
                    }
                ),
                json.dumps({"action": "delete_msg", "params": {"message_id": 999}, "echo": "DEL1"}),
                "not-valid-json{{{",
                b"\x01\x02\x03binary",
            ]
            for frame in burst:
                await up_ws.send(frame)

            total_expected = 1 + len(burst)
            deadline = time.monotonic() + 5.0
            while len(down_received) < total_expected and time.monotonic() < deadline:
                await asyncio.sleep(0.02)
            rtask.cancel()
            await asyncio.gather(rtask, return_exceptions=True)

            self.assertEqual(len(down_received), total_expected)
            del_ts = next(ts for ts, m in down_received if isinstance(m, str) and '"DEL1"' in m)
            self.assertLess(del_ts - t0, 0.18)

            send_items = []
            for ts, m in down_received:
                if isinstance(m, str) and m.startswith("{"):
                    d = json.loads(m)
                    if str(d.get("action", "")).startswith("send_"):
                        send_items.append((ts, d["echo"], d["params"]["message"]))

            self.assertEqual([e for _, e, _ in send_items], ["FIRST", "QR_HIGH", "NORM1", "LOW1", "LOW2"])
            self.assertEqual(len(send_items[1][2][1]["data"]["file"]), len(big_b64))
            total_span = send_items[-1][0] - send_items[0][0]
            self.assertGreaterEqual(total_span, 0.58)
            for idx in (3, 4):
                gap = send_items[idx][0] - send_items[idx - 1][0]
                self.assertGreaterEqual(gap, 0.145)

            await asyncio.sleep(0.05)
            self.assertEqual(len(up_received_events), 1)

    async def test_write_lock_block_expires_before_send_never_leaks(self) -> None:
        """回归 P1-1：下游写锁阻塞超过 max_age_s 后，过期消息必须被放弃并立刻回 retcode=10004，解锁后绝不发往协议端。"""
        up_port = free_port()
        px_port = free_port()
        up_connected = asyncio.Event()
        up_ws_holder: list[ServerConnection] = []

        async def mock_nonebot(ws: ServerConnection) -> None:
            up_ws_holder.append(ws)
            up_connected.set()
            await ws.wait_closed()

        srv = await ws_serve(mock_nonebot, "127.0.0.1", up_port, compression=None)
        self._servers.append(srv)

        cfg = ChannelConfig(
            name="test-wlock-ttl",
            listen_host="127.0.0.1",
            listen_port=px_port,
            upstream_url=f"ws://127.0.0.1:{up_port}/onebot/v11/ws",
            base_interval_s=0.12,
            jitter_s=0.0,
            max_queue_size=8,
            max_est_wait_s=5.0,
            max_age_s=0.25,
            downstream_ping_interval_s=None,
            upstream_ping_interval_s=None,
        )
        app = await self._start_proxy(cfg)
        rt = app.runtimes[0]

        async with ws_connect(f"ws://127.0.0.1:{px_port}/onebot/v11/ws", compression=None, proxy=None) as down_ws:
            await asyncio.wait_for(up_connected.wait(), timeout=2.0)
            up_ws = up_ws_holder[0]

            # 预热 1 条触发冷却
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "warm"}, "echo": "warm"}))
            self.assertEqual(json.loads(await asyncio.wait_for(down_ws.recv(), 2.0))["echo"], "warm")

            # 模拟一条直通控制指令阻塞下游写锁超过 max_age_s=0.25s
            writer = rt._active_session.downstream_ws
            orig_send = writer.send
            locked, release = asyncio.Event(), asyncio.Event()

            async def delayed_send(data: Any) -> Any:
                if isinstance(data, str) and '"get_status"' in data:
                    locked.set()
                    await release.wait()
                return await orig_send(data)

            writer.send = delayed_send  # type: ignore[method-assign]

            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "二维码有效期"}, "echo": "qr"}))
            await up_ws.send(json.dumps({"action": "get_status", "params": {}, "echo": "ctrl"}))
            await asyncio.wait_for(locked.wait(), timeout=1.0)

            # 在写锁尚未释放前，调用方就应在 ~0.25s 收到代理合成的 retcode=10004 过期失败回包！
            err_reply = json.loads(await asyncio.wait_for(up_ws.recv(), timeout=1.0))
            self.assertEqual(err_reply["echo"], "qr")
            self.assertEqual(err_reply["status"], "failed")
            self.assertEqual(err_reply["retcode"], 10004)
            self.assertEqual(rt.stats.dropped_expired, 1)

            # 释放写锁后，下游只能收到 ctrl，绝不能收到过期的 qr！
            release.set()
            ctrl_msg = json.loads(await asyncio.wait_for(down_ws.recv(), timeout=1.0))
            self.assertEqual(ctrl_msg["echo"], "ctrl")
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(down_ws.recv(), timeout=0.2)
            self.assertEqual(rt.stats.sent_high, 0)

    async def test_per_call_short_timeout_rejected_immediately(self) -> None:
        """回归 P1-3：单次调用指定 _timeout=0.05s 且冷却需 0.25s，应在入队前直接回 10004，下游绝不收到迟到帧。"""
        up_port = free_port()
        px_port = free_port()
        up_connected = asyncio.Event()
        up_ws_holder: list[ServerConnection] = []

        async def mock_nonebot(ws: ServerConnection) -> None:
            up_ws_holder.append(ws)
            up_connected.set()
            await ws.wait_closed()

        srv = await ws_serve(mock_nonebot, "127.0.0.1", up_port, compression=None)
        self._servers.append(srv)

        cfg = ChannelConfig(
            name="test-short-timeout",
            listen_host="127.0.0.1",
            listen_port=px_port,
            upstream_url=f"ws://127.0.0.1:{up_port}/onebot/v11/ws",
            base_interval_s=0.25,
            jitter_s=0.0,
            max_age_s=22.0,
            downstream_ping_interval_s=None,
            upstream_ping_interval_s=None,
        )
        app = await self._start_proxy(cfg)

        async with ws_connect(f"ws://127.0.0.1:{px_port}/onebot/v11/ws", compression=None, proxy=None) as down_ws:
            await asyncio.wait_for(up_connected.wait(), timeout=2.0)
            up_ws = up_ws_holder[0]

            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "warm"}, "echo": "warm"}))
            self.assertEqual(json.loads(await asyncio.wait_for(down_ws.recv(), 2.0))["echo"], "warm")

            t0 = time.monotonic()
            await up_ws.send(
                json.dumps(
                    {
                        "action": "send_group_msg",
                        "params": {"group_id": 1, "message": "有效期为 1 分钟", "_timeout": 0.05},
                        "echo": "short",
                    }
                )
            )
            reply = json.loads(await asyncio.wait_for(up_ws.recv(), timeout=0.05))
            self.assertLess(time.monotonic() - t0, 0.05)
            self.assertEqual(reply["echo"], "short")
            self.assertEqual(reply["retcode"], 10004)
            self.assertEqual(app.runtimes[0].stats.dropped_overload, 1)

            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(down_ws.recv(), timeout=0.35)
            self.assertEqual(app.runtimes[0].stats.sent_high, 0)

    async def test_rejected_reconnect_does_not_kick_healthy_session(self) -> None:
        """回归 P1-4：健康旧连接在线且有排队消息时，若新候选连接被上游 403 拒连，绝不能踢掉旧连接或丢弃其队列。"""
        up_port = free_port()
        px_port = free_port()
        calls = 0
        up_ws_holder: list[ServerConnection] = []
        first_up_ready = asyncio.Event()

        async def reject_second(_conn: ServerConnection, _req: Request) -> Response | None:
            nonlocal calls
            calls += 1
            if calls == 2:
                return Response(403, "Forbidden", Headers(), b"bad auth")
            return None

        async def mock_up(ws: ServerConnection) -> None:
            up_ws_holder.append(ws)
            first_up_ready.set()
            await ws.wait_closed()

        srv = await ws_serve(mock_up, "127.0.0.1", up_port, process_request=reject_second, compression=None)
        self._servers.append(srv)

        cfg = ChannelConfig(
            name="test-safe-reconn",
            listen_host="127.0.0.1",
            listen_port=px_port,
            upstream_url=f"ws://127.0.0.1:{up_port}/onebot/v11/ws",
            base_interval_s=0.25,
            jitter_s=0.0,
            downstream_ping_interval_s=None,
            upstream_ping_interval_s=None,
        )
        app = await self._start_proxy(cfg)
        rt = app.runtimes[0]

        async with ws_connect(f"ws://127.0.0.1:{px_port}/onebot/v11/ws", compression=None, proxy=None) as c1:
            await asyncio.wait_for(first_up_ready.wait(), timeout=2.0)
            up1 = up_ws_holder[0]

            await up1.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "warm"}, "echo": "w"}))
            self.assertEqual(json.loads(await asyncio.wait_for(c1.recv(), 2.0))["echo"], "w")

            # 给健康会话排入 1 条待发消息
            await up1.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "keep-me"}, "echo": "keep"}))
            await asyncio.sleep(0.03)
            self.assertEqual(rt.snapshot()["queue_depth"], 1)

            # 发起第二个被上游 403 拒绝的候选连接
            async with ws_connect(f"ws://127.0.0.1:{px_port}/onebot/v11/ws", compression=None, proxy=None) as c2:
                with self.assertRaises(ConnectionClosed) as cm:
                    await asyncio.wait_for(c2.recv(), timeout=2.0)
                self.assertEqual(cm.exception.rcvd.code if cm.exception.rcvd else None, 1008)

            # 健康旧连接 c1 必须依然活着，并且排队中的 keep-me 完整送达，0 断连丢弃！
            kept = json.loads(await asyncio.wait_for(c1.recv(), timeout=1.0))
            self.assertEqual(kept["echo"], "keep")
            self.assertTrue(rt.stats.connected)
            self.assertEqual(rt.stats.dropped_disconnect, 0)

    async def test_binary_json_throttled_and_external_merge_echo_preserved_and_diagnostics_sanitized(self) -> None:
        """回归 P2-5/P2-7/P2-8：二进制 JSON 正常节流、外部 __ob11_merge__: 不被误吞、URL 标记不泄露进日志与 snapshot。"""
        up_port = free_port()
        px_port = free_port()
        up_connected = asyncio.Event()
        up_ws_holder: list[ServerConnection] = []

        async def mock_up(ws: ServerConnection) -> None:
            up_ws_holder.append(ws)
            up_connected.set()
            await ws.wait_closed()

        srv = await ws_serve(mock_up, "127.0.0.1", up_port, compression=None)
        self._servers.append(srv)

        buf = io.StringIO()
        handler = logging.StreamHandler(buf)
        prior_level = proxy_mod.LOG.level
        proxy_mod.LOG.setLevel(logging.INFO)
        proxy_mod.LOG.addHandler(handler)
        try:
            cfg = ChannelConfig(
                name="test-p2",
                listen_host="127.0.0.1",
                listen_port=px_port,
                upstream_url=f"ws://user:secret@127.0.0.1:{up_port}/ws?access_token=mock_marker",
                base_interval_s=0.22,
                jitter_s=0.0,
                coalesce=CoalesceRules(enabled=False),
                downstream_ping_interval_s=None,
                upstream_ping_interval_s=None,
            )
            app = await self._start_proxy(cfg)
            rt = app.runtimes[0]

            async with ws_connect(f"ws://127.0.0.1:{px_port}/ws?extra=mock_marker2", compression=None, proxy=None) as down_ws:
                await asyncio.wait_for(up_connected.wait(), timeout=2.0)
                up_ws = up_ws_holder[0]

                # P2-5: snapshot 和所有日志均不得包含 secret / mock_marker
                snap_str = json.dumps(rt.snapshot())
                logs = buf.getvalue()
                for marker in ("mock_marker", "mock_marker2", "secret"):
                    self.assertNotIn(marker, snap_str)
                    self.assertNotIn(marker, logs)

                # P2-7: 外部合法 echo 以 __ob11_merge__: 开头，绝不能被误吞
                for echo in ("__ob11_merge__:external", "plain"):
                    await up_ws.send(json.dumps({"action": "get_status", "echo": echo}))
                    q = json.loads(await asyncio.wait_for(down_ws.recv(), timeout=1.0))
                    await down_ws.send(json.dumps({"status": "ok", "retcode": 0, "echo": q["echo"]}))
                r1 = json.loads(await asyncio.wait_for(up_ws.recv(), timeout=1.0))
                r2 = json.loads(await asyncio.wait_for(up_ws.recv(), timeout=1.0))
                self.assertEqual([r1["echo"], r2["echo"]], ["__ob11_merge__:external", "plain"])

                # P2-8: 二进制 JSON 发送帧必须进入节流队列而非直通
                t0 = time.monotonic()
                await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "bin0"}, "echo": "b0"}).encode("utf-8"))
                await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "bin1"}, "echo": "b1"}).encode("utf-8"))
                m0 = await asyncio.wait_for(down_ws.recv(), timeout=1.0)
                m1 = await asyncio.wait_for(down_ws.recv(), timeout=1.0)
                elapsed = time.monotonic() - t0
                self.assertIsInstance(m0, bytes)
                self.assertIsInstance(m1, bytes)
                self.assertGreaterEqual(elapsed, 0.19)
                self.assertEqual(rt.stats.sent_throttled, 2)
        finally:
            proxy_mod.LOG.removeHandler(handler)
            proxy_mod.LOG.setLevel(prior_level)

    async def test_default_coalesce_disabled_keeps_independent_recall_frames(self) -> None:
        """回归 P1-2：默认关闭合批时，同群两条 LOW 回执各自独立成帧、各自拥有独立 message_id，单条撤回绝不误伤。"""
        up_port = free_port()
        px_port = free_port()
        up_connected = asyncio.Event()
        up_ws_holder: list[ServerConnection] = []

        async def mock_up(ws: ServerConnection) -> None:
            up_ws_holder.append(ws)
            up_connected.set()
            await ws.wait_closed()

        srv = await ws_serve(mock_up, "127.0.0.1", up_port, compression=None)
        self._servers.append(srv)

        cfg = ChannelConfig(
            name="test-default-no-merge",
            listen_host="127.0.0.1",
            listen_port=px_port,
            upstream_url=f"ws://127.0.0.1:{up_port}/onebot/v11/ws",
            base_interval_s=0.12,
            jitter_s=0.0,
            downstream_ping_interval_s=None,
            upstream_ping_interval_s=None,
        )
        app = await self._start_proxy(cfg)

        async with ws_connect(f"ws://127.0.0.1:{px_port}/onebot/v11/ws", compression=None, proxy=None) as down_ws:
            await asyncio.wait_for(up_connected.wait(), timeout=2.0)
            up_ws = up_ws_holder[0]

            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 42, "message": "退款成功 A"}, "echo": "A"}))
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 42, "message": "退款成功 B"}, "echo": "B"}))
            m1 = json.loads(await asyncio.wait_for(down_ws.recv(), timeout=1.0))
            m2 = json.loads(await asyncio.wait_for(down_ws.recv(), timeout=1.0))
            self.assertEqual([m1["echo"], m2["echo"]], ["A", "B"])
            self.assertEqual(app.runtimes[0].stats.merged_batches, 0)

    async def test_high_priority_evicts_low_when_queue_full_and_synthesizes_echo(self) -> None:
        up_port = free_port()
        px_port = free_port()
        up_connected = asyncio.Event()
        up_ws_holder: list[ServerConnection] = []
        up_responses: list[dict[str, Any]] = []

        async def mock_nonebot(ws: ServerConnection) -> None:
            up_ws_holder.append(ws)
            up_connected.set()
            try:
                async for msg in ws:
                    up_responses.append(json.loads(msg))
            except ConnectionClosed:
                pass

        srv = await ws_serve(mock_nonebot, "127.0.0.1", up_port, compression=None)
        self._servers.append(srv)

        cfg = ChannelConfig(
            name="test-evict",
            listen_host="127.0.0.1",
            listen_port=px_port,
            upstream_url=f"ws://127.0.0.1:{up_port}/onebot/v11/ws",
            base_interval_s=0.25,
            jitter_s=0.0,
            max_queue_size=2,
            max_est_wait_s=5.0,
            max_age_s=5.0,
            downstream_ping_interval_s=None,
            upstream_ping_interval_s=None,
        )
        app = await self._start_proxy(cfg)

        down_received: list[dict[str, Any]] = []
        warmup_seen = asyncio.Event()
        async with ws_connect(f"ws://127.0.0.1:{px_port}/onebot/v11/ws", compression=None, proxy=None) as down_ws:
            await asyncio.wait_for(up_connected.wait(), timeout=3.0)
            up_ws = up_ws_holder[0]

            async def reader() -> None:
                try:
                    async for m in down_ws:
                        d = json.loads(m)
                        down_received.append(d)
                        if d.get("echo") == "L0":
                            warmup_seen.set()
                except ConnectionClosed:
                    pass

            rtask = asyncio.create_task(reader())
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "投币成功！0"}, "echo": "L0"}))
            await asyncio.wait_for(warmup_seen.wait(), timeout=2.0)
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 2, "message": "投币成功！1"}, "echo": "L1"}))
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 3, "message": "投币成功！2"}, "echo": "L2"}))
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 4, "message": "这是取币，二维码有效期120秒"}, "echo": "QR_VIP"}))

            await asyncio.sleep(0.95)
            rtask.cancel()
            await asyncio.gather(rtask, return_exceptions=True)

            sent_echos = [d["echo"] for d in down_received]
            evicted_echos = [r["echo"] for r in up_responses if r.get("retcode") == 10004]
            self.assertIn("QR_VIP", sent_echos)
            self.assertEqual(sent_echos[0], "L0")
            self.assertEqual(sent_echos[1], "QR_VIP")
            self.assertEqual(len(evicted_echos), 1)
            self.assertEqual(app.runtimes[0].snapshot()["dropped_evicted"], 1)

    async def test_queue_full_and_est_wait_and_real_queue_expiry_separately(self) -> None:
        """拆分验证三个独立路径：队列满(drop_full)、预估超时(drop_overload)、实际队列过期(dropped_expired)。"""
        # 1) 独立验证 drop_full（满队列且同级无可淘汰低优）
        up_port1 = free_port()
        px_port1 = free_port()
        up_conn1 = asyncio.Event()
        up_ws1: list[ServerConnection] = []
        up_resp1: list[dict[str, Any]] = []

        async def mock_nb1(ws: ServerConnection) -> None:
            up_ws1.append(ws)
            up_conn1.set()
            try:
                async for msg in ws:
                    up_resp1.append(json.loads(msg))
            except ConnectionClosed:
                pass

        srv1 = await ws_serve(mock_nb1, "127.0.0.1", up_port1, compression=None)
        self._servers.append(srv1)
        cfg1 = ChannelConfig(
            name="test-drop-full",
            listen_host="127.0.0.1",
            listen_port=px_port1,
            upstream_url=f"ws://127.0.0.1:{up_port1}/ws",
            base_interval_s=0.30,
            jitter_s=0.0,
            max_queue_size=1,
            max_est_wait_s=5.0,
            max_age_s=5.0,
            downstream_ping_interval_s=None,
            upstream_ping_interval_s=None,
        )
        app1 = await self._start_proxy(cfg1)
        rt1 = app1.runtimes[0]
        w1_seen = asyncio.Event()
        async with ws_connect(f"ws://127.0.0.1:{px_port1}/ws", compression=None, proxy=None) as down1:
            await asyncio.wait_for(up_conn1.wait(), timeout=2.0)

            async def r1() -> None:
                try:
                    async for m in down1:
                        if json.loads(m).get("echo") == "W1":
                            w1_seen.set()
                except ConnectionClosed:
                    pass

            rt1_task = asyncio.create_task(r1())
            await up_ws1[0].send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "w"}, "echo": "W1"}))
            await asyncio.wait_for(w1_seen.wait(), timeout=2.0)
            await up_ws1[0].send(json.dumps({"action": "send_group_msg", "params": {"group_id": 2, "message": "投币成功！1"}, "echo": "Q1"}))
            await up_ws1[0].send(json.dumps({"action": "send_group_msg", "params": {"group_id": 3, "message": "投币成功！2"}, "echo": "Q2_FULL"}))
            await asyncio.sleep(0.10)
            rt1_task.cancel()
            await asyncio.gather(rt1_task, return_exceptions=True)

            full_fails = [r for r in up_resp1 if r.get("echo") == "Q2_FULL" and r.get("retcode") == 10004]
            self.assertEqual(len(full_fails), 1)
            self.assertIn("queue full", full_fails[0].get("message", ""))
            self.assertEqual(rt1.stats.dropped_overload, 1)
            self.assertEqual(rt1.stats.dropped_expired, 0)

        # 2) 独立验证 drop_overload（max_est_wait_s 准入超限）
        up_port2 = free_port()
        px_port2 = free_port()
        up_conn2 = asyncio.Event()
        up_ws2: list[ServerConnection] = []
        up_resp2: list[dict[str, Any]] = []

        async def mock_nb2(ws: ServerConnection) -> None:
            up_ws2.append(ws)
            up_conn2.set()
            try:
                async for msg in ws:
                    up_resp2.append(json.loads(msg))
            except ConnectionClosed:
                pass

        srv2 = await ws_serve(mock_nb2, "127.0.0.1", up_port2, compression=None)
        self._servers.append(srv2)
        cfg2 = ChannelConfig(
            name="test-est-wait",
            listen_host="127.0.0.1",
            listen_port=px_port2,
            upstream_url=f"ws://127.0.0.1:{up_port2}/ws",
            base_interval_s=0.40,
            jitter_s=0.0,
            max_queue_size=8,
            max_est_wait_s=0.20,
            max_age_s=5.0,
            downstream_ping_interval_s=None,
            upstream_ping_interval_s=None,
        )
        app2 = await self._start_proxy(cfg2)
        rt2 = app2.runtimes[0]
        w2_seen = asyncio.Event()
        async with ws_connect(f"ws://127.0.0.1:{px_port2}/ws", compression=None, proxy=None) as down2:
            await asyncio.wait_for(up_conn2.wait(), timeout=2.0)

            async def r2() -> None:
                try:
                    async for m in down2:
                        if json.loads(m).get("echo") == "W2":
                            w2_seen.set()
                except ConnectionClosed:
                    pass

            rt2_task = asyncio.create_task(r2())
            await up_ws2[0].send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "w"}, "echo": "W2"}))
            await asyncio.wait_for(w2_seen.wait(), timeout=2.0)
            await up_ws2[0].send(json.dumps({"action": "send_group_msg", "params": {"group_id": 2, "message": "投币成功！over"}, "echo": "OVER_WAIT"}))
            await asyncio.sleep(0.10)
            rt2_task.cancel()
            await asyncio.gather(rt2_task, return_exceptions=True)

            over_fails = [r for r in up_resp2 if r.get("echo") == "OVER_WAIT" and r.get("retcode") == 10004]
            self.assertEqual(len(over_fails), 1)
            self.assertIn("overloaded", over_fails[0].get("message", ""))
            self.assertEqual(rt2.stats.dropped_overload, 1)
            self.assertEqual(rt2.stats.dropped_expired, 0)

        # 3) 独立验证真实队列过期（dropped_expired == 1 且 dropped_overload == 0）
        up_port = free_port()
        px_port = free_port()
        up_connected = asyncio.Event()
        up_ws_holder: list[ServerConnection] = []
        up_responses: list[dict[str, Any]] = []

        async def mock_nonebot(ws: ServerConnection) -> None:
            up_ws_holder.append(ws)
            up_connected.set()
            try:
                async for msg in ws:
                    up_responses.append(json.loads(msg))
            except ConnectionClosed:
                pass

        srv = await ws_serve(mock_nonebot, "127.0.0.1", up_port, compression=None)
        self._servers.append(srv)

        # 2×0.16s=0.32s < max_age_s=0.42s < 3×0.16s=0.48s，确保 H1/H2 稳定准入发出、LOW_EXP 稳定在队列中真实过期
        cfg = ChannelConfig(
            name="test-real-expire",
            listen_host="127.0.0.1",
            listen_port=px_port,
            upstream_url=f"ws://127.0.0.1:{up_port}/onebot/v11/ws",
            base_interval_s=0.16,
            jitter_s=0.0,
            max_queue_size=6,
            max_est_wait_s=5.0,
            max_age_s=0.42,
            priority=PriorityRules(aging_promote_s=10.0),
            downstream_ping_interval_s=None,
            upstream_ping_interval_s=None,
        )
        app = await self._start_proxy(cfg)
        rt = app.runtimes[0]

        down_received: list[dict[str, Any]] = []
        w_seen = asyncio.Event()
        async with ws_connect(f"ws://127.0.0.1:{px_port}/onebot/v11/ws", compression=None, proxy=None) as down_ws:
            await asyncio.wait_for(up_connected.wait(), timeout=2.0)
            up_ws = up_ws_holder[0]

            async def reader() -> None:
                try:
                    async for m in down_ws:
                        d = json.loads(m)
                        down_received.append(d)
                        if d.get("echo") == "W":
                            w_seen.set()
                except ConnectionClosed:
                    pass

            rtask = asyncio.create_task(reader())

            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "w"}, "echo": "W"}))
            await asyncio.wait_for(w_seen.wait(), timeout=2.0)
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 2, "message": "投币成功！slow"}, "echo": "LOW_EXP"}))
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 3, "message": "二维码有效期120秒"}, "echo": "H1"}))
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 4, "message": "二维码有效期120秒"}, "echo": "H2"}))

            await asyncio.sleep(0.70)
            rtask.cancel()
            await asyncio.gather(rtask, return_exceptions=True)

            sent_echos = [d["echo"] for d in down_received]
            failed_echos = [r["echo"] for r in up_responses if r.get("retcode") == 10004]
            self.assertEqual(sent_echos, ["W", "H1", "H2"])
            self.assertEqual(failed_echos, ["LOW_EXP"])
            self.assertEqual(rt.stats.dropped_expired, 1)
            self.assertEqual(rt.stats.dropped_overload, 0)

    async def test_preemption_and_cross_reconnect_pacing_and_disconnect_drop(self) -> None:
        up_port = free_port()
        px_port = free_port()
        up_ws_list: list[ServerConnection] = []
        up_ready = asyncio.Event()

        async def mock_nonebot(ws: ServerConnection) -> None:
            up_ws_list.append(ws)
            up_ready.set()
            try:
                async for _ in ws:
                    pass
            except ConnectionClosed:
                pass

        srv = await ws_serve(mock_nonebot, "127.0.0.1", up_port, compression=None)
        self._servers.append(srv)

        cfg = ChannelConfig(
            name="test-preempt",
            listen_host="127.0.0.1",
            listen_port=px_port,
            upstream_url=f"ws://127.0.0.1:{up_port}/onebot/v11/ws",
            base_interval_s=0.35,
            jitter_s=0.0,
            max_queue_size=10,
            max_est_wait_s=10.0,
            max_age_s=10.0,
            downstream_ping_interval_s=None,
            upstream_ping_interval_s=None,
        )
        await self._start_proxy(cfg)

        c1 = await ws_connect(f"ws://127.0.0.1:{px_port}/onebot/v11/ws", compression=None, proxy=None)
        await asyncio.wait_for(up_ready.wait(), timeout=2.0)
        up1 = up_ws_list[-1]
        await up1.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "c1-0"}}))
        first_msg = await asyncio.wait_for(c1.recv(), timeout=1.0)
        t_first = time.monotonic()
        self.assertIn("c1-0", first_msg)

        await up1.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "c1-drop1"}}))
        await up1.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "c1-drop2"}}))
        await asyncio.sleep(0.03)

        up_ready.clear()
        c2 = await ws_connect(f"ws://127.0.0.1:{px_port}/onebot/v11/ws", compression=None, proxy=None)
        await asyncio.wait_for(up_ready.wait(), timeout=2.0)
        up2 = up_ws_list[-1]

        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(c1.recv(), timeout=1.0)

        await up2.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "c2-0"}}))
        second_msg = await asyncio.wait_for(c2.recv(), timeout=1.5)
        t_second = time.monotonic()
        self.assertIn("c2-0", second_msg)
        self.assertGreaterEqual(t_second - t_first, 0.32)

        await c2.close()

    async def test_healthz_and_upstream_rejection_close_codes(self) -> None:
        rej_port = free_port()
        dead_port = free_port()
        px_rej_port = free_port()
        px_dead_port = free_port()

        async def reject_403(_conn: ServerConnection, _req: Request) -> Response:
            return Response(403, "Forbidden", Headers(), b"bad token")

        srv = await ws_serve(lambda ws: asyncio.sleep(1), "127.0.0.1", rej_port, process_request=reject_403)
        self._servers.append(srv)

        app = ProxyApp(
            [
                ChannelConfig(
                    name="rej",
                    listen_host="127.0.0.1",
                    listen_port=px_rej_port,
                    upstream_url=f"ws://127.0.0.1:{rej_port}/onebot/v11/ws",
                    upstream_open_timeout_s=2.0,
                ),
                ChannelConfig(
                    name="dead",
                    listen_host="127.0.0.1",
                    listen_port=px_dead_port,
                    upstream_url=f"ws://127.0.0.1:{dead_port}/onebot/v11/ws",
                    upstream_open_timeout_s=1.0,
                ),
            ]
        )
        await app.start()
        self._apps.append(app)

        def fetch_health() -> tuple[int, dict[str, Any]]:
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            with opener.open(f"http://127.0.0.1:{px_rej_port}/healthz", timeout=3) as r:
                return r.status, json.loads(r.read().decode("utf-8"))

        status, body = await asyncio.to_thread(fetch_health)
        self.assertEqual(status, 200)
        self.assertEqual(body["status"], "ok")
        self.assertEqual(len(body["channels"]), 2)

        async with ws_connect(f"ws://127.0.0.1:{px_rej_port}/onebot/v11/ws", proxy=None) as ws:
            with self.assertRaises(ConnectionClosed) as cm:
                await asyncio.wait_for(ws.recv(), timeout=3.0)
            self.assertEqual(cm.exception.rcvd.code if cm.exception.rcvd else None, 1008)

        async with ws_connect(f"ws://127.0.0.1:{px_dead_port}/onebot/v11/ws", proxy=None) as ws:
            with self.assertRaises(ConnectionClosed) as cm:
                await asyncio.wait_for(ws.recv(), timeout=3.0)
            self.assertEqual(cm.exception.rcvd.code if cm.exception.rcvd else None, 1014)

    async def test_preempt_during_slow_upstream_handshake_cancels_promptly(self) -> None:
        up_port = free_port()
        px_port = free_port()
        call_num = 0
        active_up = 0
        max_active_up = 0
        second_connected = asyncio.Event()

        async def slow_first_handshake(_conn: ServerConnection, _req: Request) -> Response | None:
            nonlocal call_num
            call_num += 1
            if call_num == 1:
                await asyncio.sleep(5.0)
            return None

        async def mock_up(ws: ServerConnection) -> None:
            nonlocal active_up, max_active_up
            active_up += 1
            max_active_up = max(max_active_up, active_up)
            second_connected.set()
            try:
                async for _ in ws:
                    pass
            except ConnectionClosed:
                pass
            finally:
                active_up -= 1

        srv = await ws_serve(mock_up, "127.0.0.1", up_port, process_request=slow_first_handshake, compression=None)
        self._servers.append(srv)

        cfg = ChannelConfig(
            name="test-slow-hs",
            listen_host="127.0.0.1",
            listen_port=px_port,
            upstream_url=f"ws://127.0.0.1:{up_port}/onebot/v11/ws",
            upstream_open_timeout_s=8.0,
            downstream_ping_interval_s=None,
            upstream_ping_interval_s=None,
        )
        await self._start_proxy(cfg)

        c1 = await ws_connect(f"ws://127.0.0.1:{px_port}/onebot/v11/ws", proxy=None)
        await asyncio.sleep(0.08)

        t0 = time.monotonic()
        c2 = await ws_connect(f"ws://127.0.0.1:{px_port}/onebot/v11/ws", proxy=None)
        await asyncio.wait_for(second_connected.wait(), timeout=2.0)
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 1.0)
        self.assertEqual(max_active_up, 1)

        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(c1.recv(), timeout=1.0)
        await c2.close()

    async def test_same_group_coalesce_reply_to_at_and_echo_fanout_and_suffix_isolation(self) -> None:
        """验证显式开启合批：同群无后缀 LOW 合并 + reply 转 @ + 扇出原 echo + 后缀动作绝不合批。"""
        up_port = free_port()
        px_port = free_port()
        up_connected = asyncio.Event()
        up_ws_holder: list[ServerConnection] = []
        up_echo_responses: list[dict[str, Any]] = []

        async def mock_nonebot(ws: ServerConnection) -> None:
            up_ws_holder.append(ws)
            up_connected.set()
            try:
                async for msg in ws:
                    d = json.loads(msg)
                    if "echo" in d:
                        up_echo_responses.append(d)
            except ConnectionClosed:
                pass

        srv = await ws_serve(mock_nonebot, "127.0.0.1", up_port, compression=None)
        self._servers.append(srv)

        cfg = ChannelConfig(
            name="test-coalesce",
            listen_host="127.0.0.1",
            listen_port=px_port,
            upstream_url=f"ws://127.0.0.1:{up_port}/onebot/v11/ws",
            base_interval_s=0.22,
            burst_interval_s=0.14,
            burst_enter_queue=3,
            burst_exit_queue=1,
            jitter_s=0.0,
            max_queue_size=12,
            max_est_wait_s=10.0,
            max_age_s=10.0,
            downstream_ping_interval_s=None,
            upstream_ping_interval_s=None,
            coalesce=CoalesceRules(enabled=True, max_merge_count=4, max_merge_chars=1500),
        )
        app = await self._start_proxy(cfg)

        down_received: list[dict[str, Any]] = []
        async with ws_connect(f"ws://127.0.0.1:{px_port}/onebot/v11/ws", compression=None, proxy=None) as down_ws:
            await asyncio.wait_for(up_connected.wait(), timeout=3.0)
            up_ws = up_ws_holder[0]

            await down_ws.send(json.dumps({"post_type": "message", "message_type": "group", "group_id": 888, "user_id": 11111, "message_id": -101}))
            await down_ws.send(json.dumps({"post_type": "message", "message_type": "group", "group_id": 888, "user_id": 22222, "message_id": -102}))
            await asyncio.sleep(0.03)

            async def snowluma_responder() -> None:
                msg_seq = 5000
                try:
                    async for m in down_ws:
                        d = json.loads(m)
                        down_received.append(d)
                        msg_seq += 1
                        if "echo" in d:
                            await down_ws.send(
                                json.dumps({"status": "ok", "retcode": 0, "data": {"message_id": msg_seq}, "echo": d["echo"]})
                            )
                except ConnectionClosed:
                    pass

            rtask = asyncio.create_task(snowluma_responder())

            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 999, "message": "FIRST"}, "echo": "E0"}))
            await asyncio.sleep(0.02)

            # 同群 3 条可合批无后缀 LOW + 1 条带 _async 后缀的 LOW（绝不能并入！）
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 888, "message": [{"type": "reply", "data": {"id": "-101"}}, {"type": "text", "data": {"text": "投币成功！A"}}]}, "echo": "E1"}))
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 888, "message": [{"type": "reply", "data": {"id": "-102"}}, {"type": "text", "data": {"text": "+10y，余50y"}}]}, "echo": "E2"}))
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 888, "message": [{"type": "at", "data": {"qq": "33333"}}, {"type": "text", "data": {"text": " 检测到您已成功取 20 币！"}}]}, "echo": "E3"}))
            await up_ws.send(json.dumps({"action": "send_group_msg_async", "params": {"group_id": 888, "message": "退款成功 D"}, "echo": "E4_ASYNC"}))

            deadline = time.monotonic() + 3.0
            while len(up_echo_responses) < 5 and time.monotonic() < deadline:
                await asyncio.sleep(0.02)
            rtask.cancel()
            await asyncio.gather(rtask, return_exceptions=True)

            self.assertEqual(len(down_received), 3)
            merged_frame = down_received[1]
            at_qqs = [s["data"]["qq"] for s in merged_frame["params"]["message"] if s.get("type") == "at"]
            self.assertEqual(at_qqs, ["11111", "22222", "33333"])

            # E4_ASYNC 必须独立发出且保留 send_group_msg_async 动作名！
            self.assertEqual(down_received[2]["echo"], "E4_ASYNC")
            self.assertEqual(down_received[2]["action"], "send_group_msg_async")

            got_echos = {r["echo"] for r in up_echo_responses}
            self.assertEqual(got_echos, {"E0", "E1", "E2", "E3", "E4_ASYNC"})

            snap = app.runtimes[0].snapshot()
            self.assertEqual(snap["merged_batches"], 1)
            self.assertEqual(snap["merged_saved_sends"], 2)
            self.assertEqual(snap["current_gear"], "normal")

    async def test_blocked_control_frame_does_not_reset_subsequent_send_deadline(self) -> None:
        """回归复审 P1-1：控制帧先阻塞下游写锁时，控制帧前后两条二维码请求都必须按收帧时刻过期，绝不延后发出。"""
        up_port = free_port()
        px_port = free_port()
        up_connected = asyncio.Event()
        up_ws_holder: list[ServerConnection] = []

        async def mock_nonebot(ws: ServerConnection) -> None:
            up_ws_holder.append(ws)
            up_connected.set()
            await ws.wait_closed()

        srv = await ws_serve(mock_nonebot, "127.0.0.1", up_port, compression=None)
        self._servers.append(srv)

        cfg = ChannelConfig(
            name="test-ctrl-block-order",
            listen_host="127.0.0.1",
            listen_port=px_port,
            upstream_url=f"ws://127.0.0.1:{up_port}/ws",
            base_interval_s=0.14,
            jitter_s=0.0,
            max_queue_size=12,
            max_est_wait_s=5.0,
            max_age_s=0.30,
            downstream_ping_interval_s=None,
            upstream_ping_interval_s=None,
        )
        app = await self._start_proxy(cfg)
        rt = app.runtimes[0]

        async with ws_connect(f"ws://127.0.0.1:{px_port}/ws", compression=None, proxy=None) as down_ws:
            await asyncio.wait_for(up_connected.wait(), timeout=2.0)
            up_ws = up_ws_holder[0]

            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "w"}, "echo": "W"}))
            self.assertEqual(json.loads(await asyncio.wait_for(down_ws.recv(), timeout=2.0))["echo"], "W")

            assert rt._active_session is not None
            writer = rt._active_session.downstream_ws
            orig_send = writer.send
            locked = asyncio.Event()
            release = asyncio.Event()

            async def slow_ctrl(data: Any) -> Any:
                if json.loads(data).get("action") == "get_status":
                    locked.set()
                    await release.wait()
                return await orig_send(data)

            writer.send = slow_ctrl  # type: ignore[method-assign]

            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "二维码有效期"}, "echo": "before"}))
            await up_ws.send(json.dumps({"action": "get_status", "params": {}, "echo": "ctrl"}))
            await asyncio.wait_for(locked.wait(), timeout=2.0)

            # 在控制帧已阻塞下游写锁后，再送入第二条二维码请求
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "二维码有效期", "_timeout": 0.45}, "echo": "after"}))

            # 两条二维码都必须在解锁前因超过 0.30s 截止时间各自收到 retcode=10004
            r1 = json.loads(await asyncio.wait_for(up_ws.recv(), timeout=1.0))
            r2 = json.loads(await asyncio.wait_for(up_ws.recv(), timeout=1.0))
            self.assertEqual({r1["echo"], r2["echo"]}, {"before", "after"})
            self.assertEqual(r1["retcode"], 10004)
            self.assertEqual(r2["retcode"], 10004)

            release.set()
            ctrl_frame = json.loads(await asyncio.wait_for(down_ws.recv(), timeout=1.0))
            self.assertEqual(ctrl_frame["echo"], "ctrl")
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(down_ws.recv(), timeout=0.35)
            self.assertEqual(rt.stats.sent_high, 0)
            self.assertEqual(rt.stats.dropped_expired, 2)

    async def test_concurrent_reconnect_disconnected_or_stale_candidate_cannot_preempt(self) -> None:
        """回归复审 P1-2：握手期间已断开的候选 B、以及被更新连接 C 超越的迟到候选 B 均不得踢掉健康会话。"""
        for mode in ("B_disconnected", "C_newer"):
            up_port = free_port()
            px_port = free_port()
            accepted: asyncio.Queue[ServerConnection] = asyncio.Queue()
            entered = asyncio.Event()
            release = asyncio.Event()
            count = 0

            async def gate(ws: ServerConnection, request: Request) -> Response | None:
                nonlocal count
                count += 1
                if count == 2:
                    entered.set()
                    await release.wait()
                return None

            async def mock_nonebot(ws: ServerConnection) -> None:
                accepted.put_nowait(ws)
                await ws.wait_closed()

            srv = await ws_serve(mock_nonebot, "127.0.0.1", up_port, process_request=gate, compression=None)
            self._servers.append(srv)

            cfg = ChannelConfig(
                name=f"test-reconn-{mode}",
                listen_host="127.0.0.1",
                listen_port=px_port,
                upstream_url=f"ws://127.0.0.1:{up_port}/ws",
                base_interval_s=0.60,
                jitter_s=0.0,
                downstream_ping_interval_s=None,
                upstream_ping_interval_s=None,
            )
            app = await self._start_proxy(cfg)
            rt = app.runtimes[0]
            uri = f"ws://127.0.0.1:{px_port}/ws"

            a = await ws_connect(uri, compression=None, proxy=None)
            b = None
            c = None
            try:
                up_a = await asyncio.wait_for(accepted.get(), timeout=2.0)
                await up_a.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "w"}, "echo": "W"}))
                self.assertEqual(json.loads(await asyncio.wait_for(a.recv(), timeout=2.0))["echo"], "W")
                orig_a = rt._active_session

                b = await ws_connect(uri, compression=None, proxy=None)
                await asyncio.wait_for(entered.wait(), timeout=2.0)

                if mode == "B_disconnected":
                    await b.close()
                    await up_a.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "hold"}, "echo": "waiting-A"}))
                    deadline = time.monotonic() + 1.0
                    while rt.snapshot()["queue_depth"] != 1 and time.monotonic() < deadline:
                        await asyncio.sleep(0.01)
                    target_session, target_ws = orig_a, a
                else:
                    c = await ws_connect(uri, compression=None, proxy=None)
                    up_c = await asyncio.wait_for(accepted.get(), timeout=2.0)
                    await asyncio.wait_for(a.wait_closed(), timeout=2.0)
                    deadline = time.monotonic() + 1.0
                    while rt.stats.sessions_total < 2 and time.monotonic() < deadline:
                        await asyncio.sleep(0.01)
                    target_session, target_ws = rt._active_session, c
                    await up_c.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "hold"}, "echo": "waiting-C"}))
                    deadline = time.monotonic() + 1.0
                    while rt.snapshot()["queue_depth"] != 1 and time.monotonic() < deadline:
                        await asyncio.sleep(0.01)

                release.set()
                await asyncio.sleep(0.25)

                self.assertIs(rt._active_session, target_session, msg=mode)
                self.assertIsNone(target_ws.close_code, msg=mode)
                self.assertTrue(rt.stats.connected, msg=mode)
                self.assertEqual(rt.stats.dropped_disconnect, 0, msg=mode)
                if mode == "C_newer":
                    await asyncio.wait_for(b.wait_closed(), timeout=2.0)
                    self.assertIsNotNone(b.close_code)
            finally:
                release.set()
                await a.close()
                if b is not None:
                    await b.close()
                if c is not None:
                    await c.close()

    async def test_connect_exception_log_and_load_config_redact_invalid_url(self) -> None:
        """回归复审 P2-1：错误协议导致的连接异常日志与 load_config 报错均绝不泄露 query/path/userinfo。"""
        import io
        import logging
        import tempfile
        import proxy as proxy_mod

        secret_url = "http://user:topsecret@127.0.0.1:1234/secret_path?token=mock_marker"

        # 1) load_config 校验拒绝非 ws/wss 且报错脱敏
        with tempfile.TemporaryDirectory() as td:
            cfg_file = Path(td) / "bad.json"
            cfg_file.write_text(
                json.dumps({"channels": [{"name": "bad", "listen_port": 15999, "upstream_url": secret_url}]}),
                encoding="utf-8",
            )
            with self.assertRaises(ValueError) as ctx:
                proxy_mod.load_config(cfg_file)
            err_msg = str(ctx.exception)
            self.assertNotIn("mock_marker", err_msg)
            self.assertNotIn("topsecret", err_msg)
            self.assertNotIn("secret_path", err_msg)

        # 2) 运行时直接构造非法 scheme 触发 InvalidURI 时，日志与 /healthz 均零泄露
        buf = io.StringIO()
        handler = logging.StreamHandler(buf)
        orig_level = proxy_mod.LOG.level
        proxy_mod.LOG.setLevel(logging.INFO)
        proxy_mod.LOG.addHandler(handler)
        try:
            px_port = free_port()
            cfg = ChannelConfig(
                name="test-bad-scheme",
                listen_host="127.0.0.1",
                listen_port=px_port,
                upstream_url=secret_url,
                downstream_ping_interval_s=None,
                upstream_ping_interval_s=None,
            )
            app = await self._start_proxy(cfg)
            async with ws_connect(f"ws://127.0.0.1:{px_port}/ws", compression=None, proxy=None) as client:
                await asyncio.wait_for(client.wait_closed(), timeout=2.0)
                self.assertEqual(client.close_code, 1014)
            logs = buf.getvalue()
            snap_json = json.dumps(app.health_payload())
            self.assertIn("InvalidURI", logs)
            for marker in ("mock_marker", "topsecret", "secret_path"):
                self.assertNotIn(marker, logs)
                self.assertNotIn(marker, snap_json)
        finally:
            proxy_mod.LOG.removeHandler(handler)
            proxy_mod.LOG.setLevel(orig_level)


if __name__ == "__main__":
    unittest.main(verbosity=2)
