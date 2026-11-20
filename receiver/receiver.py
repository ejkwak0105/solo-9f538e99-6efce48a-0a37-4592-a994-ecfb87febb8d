#!/usr/bin/env python3
"""本地遥测接收器：原样回显报文，可延迟回包；支持检修通知主动下发。

普通报文：原样回显（可按延迟）。
检修通知：代理在同一上游 UDP 通道发来
    NOTIFY-REQ:<32位id>:<正文>
本接收器随后沿该通道把通知正文主动下发回代理（代理再原样转给终端）：
    NOTIFY-PUSH:<32位id>:<正文>
回包使用收到请求时的源地址，因此天然只回到发起通知的那条会话通道；
既不依赖终端再发报文，也与其他会话绝对隔离。

延迟来源（优先级从高到低）：
1. 报文以 "DELAY:<秒>:" 开头时，按该秒数延迟（回包仍包含完整原始报文）；
2. 否则用环境变量 REPLY_DELAY（秒，默认 0）。

环境变量：
  RECEIVER_NAME     显示名（默认 receiver）
  LISTEN_PORT       监听端口（默认 9001）
  REPLY_DELAY       默认回包延迟秒数（默认 0）
  NOTIFY_DELAY      通知主动下发的延迟秒数（默认 0）
  NOTIFY_DISABLED   设为 1 时忽略通知（模拟接收器失联/不确认）
"""

import asyncio
import os
import re

NAME = os.environ.get("RECEIVER_NAME", "receiver")
PORT = int(os.environ.get("LISTEN_PORT", "9001"))
DEFAULT_DELAY = float(os.environ.get("REPLY_DELAY", "0"))
MAX_DELAY = float(os.environ.get("MAX_DELAY", "60"))
NOTIFY_DELAY = float(os.environ.get("NOTIFY_DELAY", "0"))
NOTIFY_DISABLED = os.environ.get("NOTIFY_DISABLED", "0") == "1"

DELAY_RE = re.compile(rb"^DELAY:([0-9]+(?:\.[0-9]+)?):")
NOTIFY_REQ_RE = re.compile(rb"^NOTIFY-REQ:([0-9a-f]{32}):(.*)$", re.S)


class ReceiverProtocol(asyncio.DatagramProtocol):
    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        m = NOTIFY_REQ_RE.match(data)
        if m:
            self._handle_notify(m.group(1), m.group(2), addr)
            return
        if not data or data.startswith(b"\x00\x00SIM-"):
            # 模拟终端的保活帧：保持会话即可，不回包、不刷日志。
            return
        delay = DEFAULT_DELAY
        d = DELAY_RE.match(data)
        if d:
            delay = min(float(d.group(1)), MAX_DELAY)
        print(f"[{NAME}] 收到 {len(data)}B 来自 {addr[0]}:{addr[1]}，{delay}s 后回包", flush=True)
        asyncio.get_running_loop().call_later(delay, self._reply, data, addr)

    def _handle_notify(self, notify_id, body, addr):
        nid = notify_id.decode()
        if NOTIFY_DISABLED:
            print(f"[{NAME}] 忽略通知 {nid[:8]}（NOTIFY_DISABLED=1）", flush=True)
            return
        print(f"[{NAME}] 收到通知 {nid[:8]}（{len(body)}B）来自 {addr[0]}:{addr[1]}，"
              f"{NOTIFY_DELAY}s 后主动下发", flush=True)
        asyncio.get_running_loop().call_later(
            NOTIFY_DELAY, self._push_notify, notify_id, body, addr)

    def _push_notify(self, notify_id, body, addr):
        frame = b"NOTIFY-PUSH:" + notify_id + b":" + body
        try:
            self.transport.sendto(frame, addr)  # 沿原上游通道主动下发
            print(f"[{NAME}] 已主动下发通知 {notify_id.decode()[:8]} 到 {addr[0]}:{addr[1]}",
                  flush=True)
        except Exception as exc:
            print(f"[{NAME}] 通知下发失败: {exc}", flush=True)

    def _reply(self, data, addr):
        try:
            self.transport.sendto(data, addr)  # 原样回显
            print(f"[{NAME}] 已回包 {len(data)}B 到 {addr[0]}:{addr[1]}", flush=True)
        except Exception as exc:
            print(f"[{NAME}] 回包失败: {exc}", flush=True)


async def main():
    loop = asyncio.get_running_loop()
    await loop.create_datagram_endpoint(
        lambda: ReceiverProtocol(), local_addr=("0.0.0.0", PORT)
    )
    print(f"[{NAME}] UDP 监听 0.0.0.0:{PORT}，默认延迟 {DEFAULT_DELAY}s", flush=True)
    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
