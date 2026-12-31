#!/usr/bin/env python3
"""ob11-rate-proxy 全面单元测试与集成压测套件（覆盖全部 P0/P1/P2 与三级业务优先级要求）。"""

from __future__ import annotations

import asyncio
import json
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
    is_send_action,
    load_config,
    normalize_action,
)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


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

    def test_build_upstream_uri(self) -> None:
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
        # P0 HIGH: 充值二维码、取币二维码、提现扫码绑定二维码（array 与 CQ 码）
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

        # P2 LOW: 投币成功、充值成功、取币成功、提现成功、加点成功、自动投币成功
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

        # P1 NORMAL: 异常告警、失败提示、查询提示、前置等待提示（全部严格断言为 NORMAL，防误杀）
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
            q.put_nowait(QueuedSend(raw, "send_group_msg", {}, tgt, prio, False, None, now))

        out = [(await q.get()).raw for _ in range(7)]
        # HIGH 先出（且 C/D 公平轮询：H_C1 -> H_D1 -> H_C2），再 NORMAL，再 LOW（A/B 公平轮询）
        self.assertEqual(out, ["H_C1", "H_D1", "H_C2", "N_A1", "L_A1", "L_B1", "L_A2"])

    async def test_aging_prevents_low_priority_starvation(self) -> None:
        q = PriorityFairSendQueue(aging_promote_s=0.15)
        old_ts = time.monotonic() - 0.25
        fresh_ts = time.monotonic()
        q.put_nowait(QueuedSend("OLD_LOW", "send_group_msg", {}, "group:1", PRIO_LOW, False, None, old_ts))
        q.put_nowait(QueuedSend("FRESH_HIGH", "send_group_msg", {}, "group:2", PRIO_HIGH, False, None, fresh_ts))

        first = await q.get()
        second = await q.get()
        self.assertEqual([first.raw, second.raw], ["OLD_LOW", "FRESH_HIGH"])

    async def test_batch_aged_low_cannot_block_fresh_high_and_aged_high_wins(self) -> None:
        """回归 P0-1：整批 aged LOW 最多交替插 1 条，绝不能连续堵死新鲜 HIGH；aged HIGH 必赢 aged LOW。"""
        q = PriorityFairSendQueue(aging_promote_s=0.15)
        old_ts = time.monotonic() - 0.30
        fresh_ts = time.monotonic()
        for i in range(4):
            q.put_nowait(QueuedSend(f"AGED_L{i}", "send_group_msg", {}, f"group:{i}", PRIO_LOW, False, None, old_ts + i * 0.001))
        q.put_nowait(QueuedSend("FRESH_H1", "send_group_msg", {}, "group:10", PRIO_HIGH, False, None, fresh_ts))
        q.put_nowait(QueuedSend("FRESH_H2", "send_group_msg", {}, "group:11", PRIO_HIGH, False, None, fresh_ts))

        out = [(await q.get()).raw for _ in range(6)]
        # 必须交替：1 条 aged LOW -> 1 条 fresh HIGH -> 1 条 aged LOW -> 1 条 fresh HIGH -> 剩余 aged LOW
        self.assertEqual(out, ["AGED_L0", "FRESH_H1", "AGED_L1", "FRESH_H2", "AGED_L2", "AGED_L3"])

        # aged HIGH 与 aged LOW 并存时，aged HIGH 必须绝对优先
        q2 = PriorityFairSendQueue(aging_promote_s=0.15)
        q2.put_nowait(QueuedSend("AGED_LOW", "send_group_msg", {}, "group:1", PRIO_LOW, False, None, old_ts - 0.05))
        q2.put_nowait(QueuedSend("AGED_HIGH", "send_group_msg", {}, "group:2", PRIO_HIGH, False, None, old_ts))
        self.assertEqual([(await q2.get()).raw, (await q2.get()).raw], ["AGED_HIGH", "AGED_LOW"])

    def test_coalesce_safety_guards_and_dual_gear_hysteresis(self) -> None:
        """验证合批安全边界（绝不合 HIGH/NORMAL/图片/未知 reply/私聊）与双档滞回防抖动。"""
        cache = MessageSenderCache(max_entries=32)
        cache.record(1001, 888, 123456)

        # 可合批：同群 LOW + 缓存命中的 reply -> 转为 @123456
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

        # 禁止合批：HIGH / NORMAL / 含图片 / 未知 reply / 私聊 / 含 CQ 码字符串
        self.assertIsNone(extract_mergeable_segments("send_group_msg", {"group_id": 888, "message": "二维码"}, PRIO_HIGH, cache))
        self.assertIsNone(extract_mergeable_segments("send_group_msg", {"group_id": 888, "message": "余额不足"}, PRIO_NORMAL, cache))
        self.assertIsNone(extract_mergeable_segments("send_private_msg", {"user_id": 123, "message": "投币成功！"}, PRIO_LOW, cache))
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
        # 空 at.qq 必须拒合并
        self.assertIsNone(
            extract_mergeable_segments(
                "send_group_msg",
                {"group_id": 888, "message": [{"type": "at", "data": {"qq": ""}}, {"type": "text", "data": {"text": "投币成功！"}}]},
                PRIO_LOW,
                cache,
            )
        )

        # 回归 P0-1：load_config 省略 burst_interval_s 且 base_interval_s=1.0 时不得报错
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

        # 双档滞回：enter=4, exit=1（在 2~3 之间不抖动）
        pacer = ChannelPacer(base_interval_s=2.0, jitter_s=0.3, burst_interval_s=1.5, burst_enter_queue=4, burst_exit_queue=1)
        self.assertFalse(pacer.in_burst)
        self.assertEqual(pacer.active_interval_s, 2.0)
        pacer.update_gear(3)
        self.assertFalse(pacer.in_burst)
        self.assertTrue(pacer.update_gear(4))
        self.assertTrue(pacer.in_burst)
        self.assertEqual(pacer.active_interval_s, 1.5)
        pacer.update_gear(2)
        self.assertTrue(pacer.in_burst, "hysteresis must hold burst gear while depth=2 > exit=1")
        self.assertTrue(pacer.update_gear(1))
        self.assertFalse(pacer.in_burst)
        self.assertEqual(pacer.active_interval_s, 2.0)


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

            # 先发 1 条首条立即触发冷却，再紧接灌入 2 条 LOW + 1 条 NORMAL + 1 条 2.5MB HIGH 二维码 + delete_msg + 非 JSON + 二进制
            t0 = time.monotonic()
            big_b64 = "base64://" + ("A" * 2_500_000)
            await down_ws.send(json.dumps({"post_type": "meta_event", "meta_event_type": "heartbeat"}))

            # 首条立发（占用第一个时间槽）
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

            # delete_msg 必须在 < 0.15s 内直通插队
            del_ts = next(ts for ts, m in down_received if isinstance(m, str) and '"DEL1"' in m)
            self.assertLess(del_ts - t0, 0.18, "delete_msg must bypass send queue")

            send_items = []
            for ts, m in down_received:
                if isinstance(m, str) and m.startswith("{"):
                    d = json.loads(m)
                    if str(d.get("action", "")).startswith("send_"):
                        send_items.append((ts, d["echo"], d["params"]["message"]))

            # 顺序必须是：FIRST（立即发） -> QR_HIGH（高优插队） -> NORM1（中优） -> LOW1 -> LOW2
            self.assertEqual([e for _, e, _ in send_items], ["FIRST", "QR_HIGH", "NORM1", "LOW1", "LOW2"])
            # 2.5MB 大图片帧原样完整
            self.assertEqual(len(send_items[1][2][1]["data"]["file"]), len(big_b64))
            # 节流不变量校验：总跨度覆盖 4 个冷却窗口，且小帧之间（不受 2.5MB 读耗时偏移）严格 >= base - jitter - 15ms
            total_span = send_items[-1][0] - send_items[0][0]
            self.assertGreaterEqual(total_span, 0.58, f"total_span={total_span:.4f}s violated 4x pacing floor")
            for idx in (3, 4):
                gap = send_items[idx][0] - send_items[idx - 1][0]
                self.assertGreaterEqual(gap, 0.145, f"gap[{idx}]={gap:.4f}s violated pacing floor")

            await asyncio.sleep(0.05)
            self.assertEqual(len(up_received_events), 1)

    async def test_high_priority_evicts_low_when_queue_full_and_synthesizes_echo(self) -> None:
        """验证：满队列时新来 HIGH 二维码会淘汰一条 LOW（给 LOW 回 retcode=10004）并让 HIGH 成功发出。"""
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
        async with ws_connect(
            f"ws://127.0.0.1:{px_port}/onebot/v11/ws",
            compression=None,
            proxy=None,
        ) as down_ws:
            await asyncio.wait_for(up_connected.wait(), timeout=3.0)
            up_ws = up_ws_holder[0]

            async def reader() -> None:
                try:
                    async for m in down_ws:
                        down_received.append(json.loads(m))
                except ConnectionClosed:
                    pass

            rtask = asyncio.create_task(reader())

            # 第 1 条触发冷却，随后 2 条 LOW 填满队列(max_queue_size=2)，再来 1 条 HIGH 二维码
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 1, "message": "投币成功！0"}, "echo": "L0"}))
            await asyncio.sleep(0.02)
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 2, "message": "投币成功！1"}, "echo": "L1"}))
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 3, "message": "投币成功！2"}, "echo": "L2"}))
            await up_ws.send(
                json.dumps(
                    {
                        "action": "send_group_msg",
                        "params": {"group_id": 4, "message": "这是取币，二维码有效期120秒"},
                        "echo": "QR_VIP",
                    }
                )
            )

            await asyncio.sleep(0.95)
            rtask.cancel()
            await asyncio.gather(rtask, return_exceptions=True)

            sent_echos = [d["echo"] for d in down_received]
            evicted_echos = [r["echo"] for r in up_responses if r.get("retcode") == 10004]
            self.assertIn("QR_VIP", sent_echos, "HIGH QR must succeed by evicting LOW")
            self.assertEqual(sent_echos[1], "QR_VIP", "HIGH QR must jump ahead of remaining LOW")
            self.assertEqual(len(evicted_echos), 1)
            self.assertIn(evicted_echos[0], {"L1", "L2"})
            self.assertEqual(app.runtimes[0].snapshot()["dropped_evicted"], 1)

    async def test_overload_and_ttl_expiry_synthesize_failed_echo(self) -> None:
        """验证 P0-1：入队超限与出队过期均合成标准 retcode=10004 echo，绝不泄漏到下游。"""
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
            name="test-overload",
            listen_host="127.0.0.1",
            listen_port=px_port,
            upstream_url=f"ws://127.0.0.1:{up_port}/onebot/v11/ws",
            base_interval_s=0.25,
            jitter_s=0.0,
            max_queue_size=2,
            max_est_wait_s=0.60,
            max_age_s=0.35,
            downstream_ping_interval_s=None,
            upstream_ping_interval_s=None,
        )
        app = await self._start_proxy(cfg)

        down_received: list[dict[str, Any]] = []
        async with ws_connect(
            f"ws://127.0.0.1:{px_port}/onebot/v11/ws",
            compression=None,
            proxy=None,
        ) as down_ws:
            await asyncio.wait_for(up_connected.wait(), timeout=3.0)
            up_ws = up_ws_holder[0]

            async def reader() -> None:
                try:
                    async for m in down_ws:
                        down_received.append(json.loads(m))
                except ConnectionClosed:
                    pass

            rtask = asyncio.create_task(reader())

            for i in range(6):
                await up_ws.send(
                    json.dumps(
                        {
                            "action": "send_group_msg",
                            "params": {"group_id": 100 + i, "message": f"m{i}"},
                            "echo": f"e{i}",
                        }
                    )
                )

            await asyncio.sleep(0.9)
            rtask.cancel()
            await asyncio.gather(rtask, return_exceptions=True)

            sent_echos = {d["echo"] for d in down_received}
            failed_echos = {r["echo"] for r in up_responses if r.get("retcode") == 10004}
            self.assertEqual(sent_echos & failed_echos, set())
            self.assertEqual(sent_echos | failed_echos, {f"e{i}" for i in range(6)})
            self.assertGreaterEqual(len(failed_echos), 3)

            snap = app.runtimes[0].snapshot()
            self.assertEqual(snap["dropped_overload"] + snap["dropped_expired"], len(failed_echos))

    async def test_preemption_and_cross_reconnect_pacing_and_disconnect_drop(self) -> None:
        """验证 P0-3 + P0-1 断连丢弃：单活抢占旧会话、跨重连保持限速、断连丢弃残留队列。"""
        up_port = free_port()
        px_port = free_port()
        active_up_count = 0
        max_concurrent_up = 0
        up_ws_list: list[ServerConnection] = []
        up_ready = asyncio.Event()

        async def mock_nonebot(ws: ServerConnection) -> None:
            nonlocal active_up_count, max_concurrent_up
            active_up_count += 1
            max_concurrent_up = max(max_concurrent_up, active_up_count)
            up_ws_list.append(ws)
            up_ready.set()
            try:
                async for _ in ws:
                    pass
            except ConnectionClosed:
                pass
            finally:
                active_up_count -= 1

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
        self.assertEqual(max_concurrent_up, 1)

        await c2.close()

    async def test_healthz_and_upstream_rejection_close_codes(self) -> None:
        """验证 P0-4 & P2：/healthz 返回 200 JSON；上游 403 -> 下游 1008；上游不可达 -> 下游 1014。"""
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
        """回归 P0-2：旧会话卡在慢握手期间被新连接抢占，应立刻取消旧握手且绝不双连上游。"""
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
        # 必须远小于 2.0s 的抢占超时（说明 C1 的慢握手被立刻取消了，而非死等 2s！）
        self.assertLess(elapsed, 1.0, f"preemption during slow handshake took too long: {elapsed:.2f}s")
        self.assertEqual(max_active_up, 1)

        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(c1.recv(), timeout=1.0)
        await c2.close()

    async def test_same_group_coalesce_reply_to_at_and_echo_fanout(self) -> None:
        """端到端验证：同群多条 LOW（含 reply 与 @）合并为 1 条发出、reply 无损转 @发送者、回包精准扇出 3 个原 echo。"""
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

            # 模拟群 888 内两条入站消息（用于填充 sender_cache）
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
                                json.dumps(
                                    {
                                        "status": "ok",
                                        "retcode": 0,
                                        "data": {"message_id": msg_seq},
                                        "echo": d["echo"],
                                    }
                                )
                            )
                except ConnectionClosed:
                    pass

            rtask = asyncio.create_task(snowluma_responder())

            # 先发 1 条跨群消息触发冷却，再瞬间灌入群 888 的 3 条 LOW + 1 条不可合并的未知 reply LOW（保序截断测试）
            await up_ws.send(json.dumps({"action": "send_group_msg", "params": {"group_id": 999, "message": "FIRST"}, "echo": "E0"}))
            await asyncio.sleep(0.02)

            await up_ws.send(
                json.dumps(
                    {
                        "action": "send_group_msg",
                        "params": {
                            "group_id": 888,
                            "message": [{"type": "reply", "data": {"id": "-101"}}, {"type": "text", "data": {"text": "投币成功！A"}}],
                        },
                        "echo": "E1",
                    }
                )
            )
            await up_ws.send(
                json.dumps(
                    {
                        "action": "send_group_msg",
                        "params": {
                            "group_id": 888,
                            "message": [{"type": "reply", "data": {"id": "-102"}}, {"type": "text", "data": {"text": "+10y，余50y"}}],
                        },
                        "echo": "E2",
                    }
                )
            )
            await up_ws.send(
                json.dumps(
                    {
                        "action": "send_group_msg",
                        "params": {
                            "group_id": 888,
                            "message": [{"type": "at", "data": {"qq": "33333"}}, {"type": "text", "data": {"text": " 检测到您已成功取 20 币！"}}],
                        },
                        "echo": "E3",
                    }
                )
            )
            # 第 4 条为未知 reply_id（缓存查不到），必须不能被强拆合批，需独立发出
            await up_ws.send(
                json.dumps(
                    {
                        "action": "send_group_msg",
                        "params": {
                            "group_id": 888,
                            "message": [{"type": "reply", "data": {"id": "-99999"}}, {"type": "text", "data": {"text": "投币成功！D"}}],
                        },
                        "echo": "E4",
                    }
                )
            )

            deadline = time.monotonic() + 3.0
            while len(up_echo_responses) < 5 and time.monotonic() < deadline:
                await asyncio.sleep(0.02)
            rtask.cancel()
            await asyncio.gather(rtask, return_exceptions=True)

            # 实际下游只应收到 3 帧：FIRST + (E1+E2+E3 合并为 1 帧) + E4（独立原样保留未知 reply）
            self.assertEqual(len(down_received), 3, f"expected 3 frames, got {len(down_received)}")
            merged_frame = down_received[1]
            self.assertEqual(merged_frame["params"]["group_id"], 888)
            segs = merged_frame["params"]["message"]
            at_qqs = [s["data"]["qq"] for s in segs if s.get("type") == "at"]
            self.assertEqual(at_qqs, ["11111", "22222", "33333"])
            joined_text = "".join(s["data"]["text"] for s in segs if s.get("type") == "text")
            self.assertIn("投币成功！A", joined_text)
            self.assertIn("+10y，余50y", joined_text)
            self.assertIn("检测到您已成功取 20 币！", joined_text)
            self.assertIn("────────", joined_text)

            # E4 必须保留原始 reply 段未被修改
            self.assertEqual(down_received[2]["echo"], "E4")
            self.assertEqual(down_received[2]["params"]["message"][0], {"type": "reply", "data": {"id": "-99999"}})

            # 模拟迟到/未知的内部 __ob11_merge__: 回包，验证会被代理吞掉绝不泄漏给 NoneBot
            await down_ws.send(
                json.dumps(
                    {
                        "status": "ok",
                        "retcode": 0,
                        "data": {"message_id": 99999},
                        "echo": "__ob11_merge__:late-stale-id",
                    }
                )
            )
            await asyncio.sleep(0.05)

            # NoneBot 必须收到全部 5 个原始 echo 的成功回包，绝不泄漏内部 __ob11_merge__ echo
            got_echos = {r["echo"] for r in up_echo_responses}
            self.assertEqual(got_echos, {"E0", "E1", "E2", "E3", "E4"})
            for r in up_echo_responses:
                self.assertEqual(r["status"], "ok")
                self.assertFalse(str(r["echo"]).startswith("__ob11_merge__:"))

            snap = app.runtimes[0].snapshot()
            self.assertEqual(snap["merged_batches"], 1)
            self.assertEqual(snap["merged_saved_sends"], 2)
            self.assertEqual(snap["current_gear"], "normal", "gear must recover to normal after queue drains")


if __name__ == "__main__":
    unittest.main(verbosity=2)
