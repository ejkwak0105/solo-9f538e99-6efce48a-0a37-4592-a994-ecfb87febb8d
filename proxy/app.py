#!/usr/bin/env python3
"""遥测 UDP 代理 + 操作网页。

功能要点：
- 按客户端 IP:端口建立会话，空闲超时（默认 5 秒）后过期；
- 建会话时把该会话固定到当前目标接收器（A/B），会话期间不随切换改变；
- 每个会话使用一条独立的、已 connect 的上游 UDP 套接字（独立本地端口），
  因此回包天然只能属于一个会话：只把该会话对应接收器的回包送回该客户端；
- 会话过期即关闭其上游端口，且端口进入冷却期不再分配，
  所以旧会话迟到的回包不可能落到同 IP:端口重建的新会话里；
- 报文与回包原样透传，不做任何修改；
- 当前目标保存在 SQLite，重启后保留；会话全在内存，重启即清空；
- 切换目标时先落库再生效，保存失败则保留原目标；
- 检修通知：网页选中活动会话并填正文，代理把通知交给该会话固定接收器，
  由接收器沿同一上游 UDP 通道主动下发；只有 ID 与在途通知匹配的下发正文
  才原样送到终端并判「已转发」，3 秒内无确认判「未确认」且通知作废；
  普通回包即使正文相同也不会被当成通知；
- 页面选择带代理实例标识与会话令牌：过期会话、重启前的旧页面一律拒绝；
  在途通知不会交给复用同 IP:端口的新会话；
- 试传区可启动本地模拟终端保活会话，并显示其实收的 UDP 内容；
- Flask 网页可切换目标、发送试传报文、下发检修通知、查看会话/通知/报文日志。
"""

import asyncio
import collections
import os
import re
import socket
import sqlite3
import threading
import time
import uuid

from flask import Flask, flash, jsonify, redirect, render_template, request, url_for

# ---------------- 配置 ----------------
UDP_LISTEN_HOST = os.environ.get("UDP_LISTEN_HOST", "0.0.0.0")
UDP_LISTEN_PORT = int(os.environ.get("UDP_LISTEN_PORT", "9000"))
HTTP_HOST = os.environ.get("HTTP_HOST", "0.0.0.0")
HTTP_PORT = int(os.environ.get("HTTP_PORT", "8080"))
DB_PATH = os.environ.get(
    "DB_PATH", os.path.join(os.path.dirname(os.path.abspath(__file__)), "proxy.db")
)
SESSION_IDLE_TIMEOUT = float(os.environ.get("SESSION_IDLE_TIMEOUT", "5"))
UPSTREAM_PORT_MIN = int(os.environ.get("UPSTREAM_PORT_MIN", "20000"))
UPSTREAM_PORT_MAX = int(os.environ.get("UPSTREAM_PORT_MAX", "29999"))
# 上游端口关闭后的冷却时间：冷却期内不再分配该端口，
# 保证旧会话迟到的回包不会被复用同端口的新会话收到。应大于接收器最大回包延迟。
UPSTREAM_PORT_COOLDOWN = float(os.environ.get("UPSTREAM_PORT_COOLDOWN", "30"))
LOG_KEEP = int(os.environ.get("LOG_KEEP", "1000"))

# 检修通知：网页提交后由接收器沿该会话原上游 UDP 通道主动下发，
# 等待接收器确认的最长时间（秒）。超时即「未确认」，通知作废。
NOTIFY_CONFIRM_TIMEOUT = float(os.environ.get("NOTIFY_CONFIRM_TIMEOUT", "3"))
# 代理实例标识：随页面一起下发，重启后变化，用于拒绝旧页面提交的选择。
BOOT_ID = uuid.uuid4().hex
# 接收器确认回包的应用层约定（同一 UDP 通道，靠标识区分，正文相同也不算确认）。
#   代理 → 接收器：NOTIFY-REQ:<32位id>:<正文>
#   接收器 → 代理：NOTIFY-PUSH:<32位id>:<正文>（沿原上游通道主动下发）
# 代理只把 PUSH 中 ID 匹配的那条待确认通知的正文转发给终端；普通回包即使正文
# 与通知完全相同，因为没有 ID 也不会被当成这次通知。
NOTIFY_REQ_PREFIX = b"NOTIFY-REQ:"
NOTIFY_PUSH_PREFIX = b"NOTIFY-PUSH:"
NOTIFY_ID_RE = rb"[0-9a-f]{32}"
NOTIFY_PUSH_RE = re.compile(
    rb"^" + re.escape(NOTIFY_PUSH_PREFIX) + rb"(" + NOTIFY_ID_RE + rb"):(.*)$", re.S)
NOTIFY_REQ_RE = re.compile(
    rb"^" + re.escape(NOTIFY_REQ_PREFIX) + rb"(" + NOTIFY_ID_RE + rb"):(.*)$", re.S)
# 通知正文上限：控制帧需一次放进一个 UDP 报文。
NOTIFY_MAX_BYTES = int(os.environ.get("NOTIFY_MAX_BYTES", "1024"))
# 网页状态轮询 / 日志展示用。
NOTIFY_KEEP = int(os.environ.get("NOTIFY_KEEP", "50"))
# 试传区模拟终端：默认保活间隔（秒），须小于会话空闲超时。
SIM_INTERVAL = float(os.environ.get("SIM_INTERVAL", "2"))
SIM_KEEP = int(os.environ.get("SIM_KEEP", "100"))
# 模拟终端的保活帧：只维持会话，接收器不处理、代理不记日志。
SIM_KEEPALIVE = b"\x00\x00SIM-KEEP"

NOTIFY_STATE_LABELS = {
    "pending": "等待确认",
    "forwarded": "已转发",
    "unconfirmed": "未确认",
    "void": "已作废",
}

RECEIVERS = {
    "A": (
        os.environ.get("RECEIVER_A_HOST", "127.0.0.1"),
        int(os.environ.get("RECEIVER_A_PORT", "9001")),
    ),
    "B": (
        os.environ.get("RECEIVER_B_HOST", "127.0.0.1"),
        int(os.environ.get("RECEIVER_B_PORT", "9002")),
    ),
}
DEFAULT_TARGET = os.environ.get("DEFAULT_TARGET", "A")


def fmt_addr(addr):
    return f"{addr[0]}:{addr[1]}"


def preview(data: bytes) -> str:
    """报文内容展示：可打印文本原样显示，否则用 hex。"""
    try:
        text = data.decode("utf-8")
        if all(ch.isprintable() or ch in "\r\n\t" for ch in text):
            return text if len(text) <= 200 else text[:200] + "…"
    except UnicodeDecodeError:
        pass
    hexed = data.hex()
    return "hex:" + (hexed if len(hexed) <= 200 else hexed[:200] + "…")


def fmt_ts(ts: float) -> str:
    return time.strftime("%H:%M:%S", time.localtime(ts)) + f".{int((ts % 1) * 1000):03d}"


# ---------------- SQLite：目标持久化 + 报文日志 ----------------
class Store:
    """线程安全的 SQLite 存取。目标(target)落库，重启后保留。"""

    def __init__(self, path):
        directory = os.path.dirname(os.path.abspath(path))
        os.makedirs(directory, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        self._conn.execute(
            """CREATE TABLE IF NOT EXISTS message_log (
                   id INTEGER PRIMARY KEY AUTOINCREMENT,
                   ts REAL NOT NULL,
                   client TEXT NOT NULL DEFAULT '',
                   session_id INTEGER NOT NULL DEFAULT 0,
                   direction TEXT NOT NULL,
                   receiver TEXT NOT NULL DEFAULT '',
                   payload TEXT NOT NULL DEFAULT '',
                   note TEXT NOT NULL DEFAULT '')"""
        )
        self._conn.commit()
        row = self._conn.execute("SELECT value FROM settings WHERE key='target'").fetchone()
        if row and row[0] in RECEIVERS:
            self._target = row[0]
        else:
            self._target = DEFAULT_TARGET if DEFAULT_TARGET in RECEIVERS else sorted(RECEIVERS)[0]
            self._conn.execute(
                "INSERT OR REPLACE INTO settings(key,value) VALUES('target',?)", (self._target,)
            )
            self._conn.commit()
        self._inserts = 0

    def get_target(self):
        with self._lock:
            return self._target

    def set_target(self, target):
        """先持久化，成功后才切换内存中的当前目标；失败则抛异常并保留原目标。"""
        if target not in RECEIVERS:
            raise ValueError(f"未知接收器: {target!r}")
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO settings(key,value) VALUES('target',?)", (target,)
            )
            self._conn.commit()
            self._target = target

    def log(self, direction, client="", session_id=0, receiver="", payload="", note=""):
        try:
            with self._lock:
                self._conn.execute(
                    "INSERT INTO message_log(ts,client,session_id,direction,receiver,payload,note)"
                    " VALUES(?,?,?,?,?,?,?)",
                    (time.time(), client, session_id, direction, receiver, payload, note),
                )
                self._conn.commit()
                self._inserts += 1
                if self._inserts % 200 == 0:
                    self._conn.execute(
                        "DELETE FROM message_log WHERE id < "
                        "(SELECT COALESCE(MIN(id),0) FROM "
                        "(SELECT id FROM message_log ORDER BY id DESC LIMIT ?))",
                        (LOG_KEEP,),
                    )
                    self._conn.commit()
        except sqlite3.Error:
            pass  # 日志失败绝不影响转发

    def recent_messages(self, limit=100):
        with self._lock:
            rows = self._conn.execute(
                "SELECT id,ts,client,session_id,direction,receiver,payload,note "
                "FROM message_log ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        cols = ("id", "ts", "client", "session_id", "direction", "receiver", "payload", "note")
        return [dict(zip(cols, r)) for r in rows]

    def latest_receiver_for_client(self, client):
        with self._lock:
            row = self._conn.execute(
                "SELECT receiver FROM message_log WHERE client=? AND direction='c2r' "
                "ORDER BY id DESC LIMIT 1",
                (client,),
            ).fetchone()
        return row[0] if row else None


# ---------------- 上游端口分配（带冷却期） ----------------
class PortAllocator:
    """显式管理上游本地端口：关闭后冷却期内不再分配，
    确保旧会话迟到的回包不会被复用同端口的新会话收到。"""

    def __init__(self, low, high, cooldown):
        self.low, self.high, self.cooldown = low, high, cooldown
        self._next = low
        self._in_use = set()
        self._closed = {}  # port -> 关闭时刻(monotonic)
        self._lock = threading.Lock()

    def allocate(self):
        with self._lock:
            now = time.monotonic()
            for _ in range(self.high - self.low + 1):
                port = self._next
                self._next += 1
                if self._next > self.high:
                    self._next = self.low
                if port in self._in_use:
                    continue
                closed_at = self._closed.get(port)
                if closed_at is not None and now - closed_at < self.cooldown:
                    continue
                self._in_use.add(port)
                self._closed.pop(port, None)
                return port
        raise RuntimeError("上游 UDP 端口耗尽")

    def release(self, port):
        with self._lock:
            self._in_use.discard(port)
            self._closed[port] = time.monotonic()

    def discard(self, port):
        """分配后绑定失败：不进入冷却，直接可用。"""
        with self._lock:
            self._in_use.discard(port)


# ---------------- 会话与转发 ----------------
class Session:
    __slots__ = (
        "id", "token", "client_addr", "receiver_name", "receiver_addr",
        "upstream_port", "transport", "state", "closed",
        "created", "last_activity", "pending",
    )

    def __init__(self, sid, client_addr):
        self.id = sid
        # 页面选择会话时须回传此令牌：旧页面、过期会话、重启前的页面都无法伪造选择。
        self.token = uuid.uuid4().hex
        self.client_addr = client_addr
        self.receiver_name = ""
        self.receiver_addr = None
        self.upstream_port = None
        self.transport = None
        self.state = "opening"  # opening -> open -> closed
        self.closed = False
        self.created = time.monotonic()
        self.last_activity = self.created
        self.pending = []


class Notification:
    """一次检修通知。仅在内存中存在：重启即消失，旧页面也会被 BOOT_ID 拒绝。"""

    __slots__ = ("id", "session_id", "session", "client", "receiver", "body",
                 "state", "note", "created", "updated", "event", "task")

    def __init__(self, session, body):
        self.id = uuid.uuid4().hex
        self.session_id = session.id
        self.session = session
        self.client = fmt_addr(session.client_addr)
        self.receiver = session.receiver_name
        self.body = body
        self.state = "pending"  # pending -> forwarded | unconfirmed | void
        self.note = ""
        self.created = time.time()
        self.updated = self.created
        self.event = None  # asyncio.Event，在事件循环线程中创建
        self.task = None

    def snapshot(self):
        return {
            "id": self.id,
            "session_id": self.session_id,
            "client": self.client,
            "receiver": self.receiver,
            "body": preview(self.body),
            "state": self.state,
            "state_label": NOTIFY_STATE_LABELS.get(self.state, self.state),
            "note": self.note,
            "created": fmt_ts(self.created),
            "updated": fmt_ts(self.updated),
        }


class ClientProtocol(asyncio.DatagramProtocol):
    """面向遥测终端的 UDP 端。"""

    def __init__(self, state):
        self.state = state

    def datagram_received(self, data, addr):
        self.state.on_client_datagram(data, addr)

    def error_received(self, exc):
        pass


class UpstreamProtocol(asyncio.DatagramProtocol):
    """每个会话一条、已 connect 到其接收器的上游 UDP 端。
    只有该会话对应接收器的回包会到达这里。"""

    def __init__(self, state):
        self.state = state
        self.session = None

    def datagram_received(self, data, addr):
        sess = self.session
        if sess is not None:
            self.state.on_upstream_datagram(sess, data)

    def error_received(self, exc):
        pass  # 如对端 ICMP 不可达，忽略


class SimProtocol(asyncio.DatagramProtocol):
    """试传区的本地模拟终端：只保持会话、记录实收内容，不主动发通知。"""

    def __init__(self, state, sim):
        self.state = state
        self.sim = sim

    def datagram_received(self, data, addr):
        self.state.on_sim_datagram(self.sim, data, addr)

    def error_received(self, exc):
        pass


class ProxyState:
    def __init__(self, store):
        self.store = store
        self.loop = None
        self.client_transport = None
        self.sessions = {}  # client_addr -> Session（仅事件循环线程修改）
        self.lock = threading.RLock()
        self.next_session_id = 1
        self.ports = PortAllocator(UPSTREAM_PORT_MIN, UPSTREAM_PORT_MAX, UPSTREAM_PORT_COOLDOWN)
        self.notifications = {}  # id -> Notification（最近 NOTIFY_KEEP 条，保序）
        self.sim_clients = {}  # sim_id -> 模拟终端

    async def start(self):
        transport, _ = await self.loop.create_datagram_endpoint(
            lambda: ClientProtocol(self),
            local_addr=(UDP_LISTEN_HOST, UDP_LISTEN_PORT),
        )
        self.client_transport = transport
        self.loop.create_task(self._sweeper())
        print(f"[proxy] 客户端 UDP 监听 {UDP_LISTEN_HOST}:{UDP_LISTEN_PORT}", flush=True)
        print(f"[proxy] 空闲会话超时 {SESSION_IDLE_TIMEOUT}s，当前目标 {self.store.get_target()}",
              flush=True)

    # ---- 客户端方向 ----
    def on_client_datagram(self, data, addr):
        now = time.monotonic()
        with self.lock:
            sess = self.sessions.get(addr)
            if sess is not None and sess.closed:
                sess = None
            if (sess is not None and sess.state == "open"
                    and now - sess.last_activity > SESSION_IDLE_TIMEOUT):
                self._close_session(sess, "idle-timeout")
                sess = None
            if sess is None:
                # 建会话：固定到“当前”目标接收器
                sess = Session(self.next_session_id, addr)
                self.next_session_id += 1
                self.sessions[addr] = sess
                sess.pending.append(data)
                self.loop.create_task(self._open_session(sess))
                return
            sess.last_activity = now
            if sess.state == "opening":
                sess.pending.append(data)
                return
        self._forward(sess, data)

    async def _open_session(self, sess):
        target = self.store.get_target()  # 建会话时固定接收器
        host, port = RECEIVERS[target]
        client = fmt_addr(sess.client_addr)
        try:
            transport = None
            upstream_port = None
            last_err = None
            for _ in range(8):
                upstream_port = self.ports.allocate()
                try:
                    transport, proto = await self.loop.create_datagram_endpoint(
                        lambda: UpstreamProtocol(self),
                        local_addr=("0.0.0.0", upstream_port),
                        remote_addr=(host, port),  # connect：只收该接收器的回包
                    )
                    break
                except OSError as exc:
                    last_err = exc
                    self.ports.discard(upstream_port)
            if transport is None:
                raise last_err or RuntimeError("无可用上游端口")
            with self.lock:
                if sess.closed:
                    transport.close()
                    self.ports.release(upstream_port)
                    return
                sess.receiver_name = target
                sess.receiver_addr = (host, port)
                sess.upstream_port = upstream_port
                sess.transport = transport
                sess.state = "open"
                proto.session = sess
                pending, sess.pending = sess.pending, []
            self.store.log("event", client=client, session_id=sess.id, receiver=target,
                           note=f"会话建立，固定到接收器 {target}（上游端口 {upstream_port}）")
            for data in pending:
                self._forward(sess, data)
        except Exception as exc:
            self.store.log("event", client=client, session_id=sess.id,
                           note=f"会话建立失败: {exc}")
            self.close_session(sess, f"open-failed: {exc}")

    def _forward(self, sess, data):
        is_keepalive = data == SIM_KEEPALIVE
        with self.lock:
            if sess.closed or sess.transport is None:
                return
            sess.last_activity = time.monotonic()
        try:
            sess.transport.sendto(data)  # 已 connect，原样发往该会话的接收器
        except Exception as exc:
            self.store.log("event", client=fmt_addr(sess.client_addr), session_id=sess.id,
                           note=f"转发失败: {exc}")
            return
        if not is_keepalive:
            self.store.log("c2r", client=fmt_addr(sess.client_addr), session_id=sess.id,
                           receiver=sess.receiver_name, payload=preview(data))

    # ---- 接收器方向 ----
    def on_upstream_datagram(self, sess, data):
        now = time.monotonic()
        with self.lock:
            if sess.closed or self.sessions.get(sess.client_addr) is not sess:
                self.store.log("drop", client=fmt_addr(sess.client_addr), session_id=sess.id,
                               receiver=sess.receiver_name, payload=preview(data),
                               note="旧会话迟到的回包，已丢弃")
                return
            if now - sess.last_activity > SESSION_IDLE_TIMEOUT:
                self._close_session(sess, "idle-timeout")
                self.store.log("drop", client=fmt_addr(sess.client_addr), session_id=sess.id,
                               receiver=sess.receiver_name, payload=preview(data),
                               note="回包到达时会话已过期，已丢弃")
                return
            sess.last_activity = now
            # 接收器下发帧：接收器沿原上游通道主动推送，带本次通知的 ID。
            # 只有 ID 与一条仍在等待的通知匹配、且属于本会话时才把正文转给终端；
            # 普通回包即使正文与通知完全相同，因为没有 ID 也不会被当成这次通知。
            # 未知或已作废的 ID（含重启后迟到的下发）一律拦截，绝不原样透传。
            push = NOTIFY_PUSH_RE.match(data)
            if push:
                self._on_notify_push(sess, push.group(1).decode(), push.group(2))
                return
            if data.startswith(NOTIFY_REQ_PREFIX):
                # 接收器把控制帧原样回显（未处理）：这不是确认，丢弃以免误导值班员。
                self.store.log("drop", client=fmt_addr(sess.client_addr), session_id=sess.id,
                               receiver=sess.receiver_name, payload=preview(data),
                               note="接收器未处理通知控制帧（原样回显），不作为确认")
                return
        self.client_transport.sendto(data, sess.client_addr)  # 原样送回该客户端
        self.store.log("r2c", client=fmt_addr(sess.client_addr), session_id=sess.id,
                       receiver=sess.receiver_name, payload=preview(data))

    # ---- 检修通知（接收器沿原上游通道主动下发） ----
    def start_notification(self, sess, body):
        """在事件循环线程中发起一次通知；返回 Notification，调用方据其结论渲染。"""
        with self.lock:
            n = Notification(sess, body)
            n.event = asyncio.Event()
            self.notifications[n.id] = n
            while len(self.notifications) > NOTIFY_KEEP:
                self.notifications.pop(next(iter(self.notifications)))
            sess.last_activity = time.monotonic()
            self.store.log("notify", client=n.client, session_id=sess.id,
                           receiver=sess.receiver_name, payload=preview(body),
                           note=f"通知 {n.id[:8]} 下发中（接收器 {sess.receiver_name} 主动下发）")
            n.task = self.loop.create_task(self._notify_flow(n))
            return n

    def notify_sync(self, session_id, token, body):
        """网页线程入口：校验页面选择后，把通知交给事件循环发起。"""
        fut = asyncio.run_coroutine_threadsafe(
            self._notify_entry(session_id, token, body), self.loop)
        return fut.result(timeout=NOTIFY_CONFIRM_TIMEOUT + 5)

    async def _notify_entry(self, session_id, token, body):
        with self.lock:
            sess = next((s for s in self.sessions.values() if s.id == session_id), None)
            if sess is None or sess.closed:
                return {"ok": False, "code": "stale",
                        "error": "所选会话已过期，请刷新页面后重选"}
            if sess.token != token:
                return {"ok": False, "code": "stale",
                        "error": "页面上的会话选择已失效（会话已重建或代理重启），请刷新页面后重选"}
            if sess.state != "open" or sess.transport is None:
                return {"ok": False, "code": "stale",
                        "error": "所选会话尚未就绪或已关闭，请刷新页面后重选"}
        n = self.start_notification(sess, body)
        await asyncio.wait([n.task])
        return {"ok": True, "notification": n.snapshot()}

    async def _notify_flow(self, n):
        sess = n.session
        frame = NOTIFY_REQ_PREFIX + n.id.encode() + b":" + n.body
        try:
            with self.lock:
                if n.state != "pending":
                    return
                if sess.closed or self.sessions.get(sess.client_addr) is not sess:
                    self._finish_notify(n, "unconfirmed", "会话已过期，通知作废，未下发")
                    return
                transport = sess.transport
            if transport is None:
                self._finish_notify(n, "unconfirmed", "上游通道不可用，通知未下发")
                return
            transport.sendto(frame)  # 同一上游 UDP 通道，由接收器主动下发
            self.store.log("notify", client=n.client, session_id=sess.id,
                           receiver=sess.receiver_name, payload=preview(n.body),
                           note=f"通知 {n.id[:8]} 已交给接收器 {n.receiver}，等待下发确认")
            await asyncio.wait_for(n.event.wait(), NOTIFY_CONFIRM_TIMEOUT)
        except asyncio.TimeoutError:
            self._finish_notify(n, "unconfirmed",
                                f"接收器 {n.receiver} 失联或 {NOTIFY_CONFIRM_TIMEOUT:g}s 内未确认；"
                                "通知随即作废")
        except asyncio.CancelledError:
            self._finish_notify(n, "void", "通知已作废（会话关闭）")
            raise
        except Exception as exc:
            self._finish_notify(n, "unconfirmed", f"下发失败：{exc}；通知随即作废")
        else:
            self._finish_notify(n, "forwarded", f"接收器 {n.receiver} 已确认下发")

    def _on_notify_push(self, sess, notify_id, body):
        """调用方持有 self.lock。接收器主动下发的正文只有在 ID 匹配时才转给终端。"""
        n = self.notifications.get(notify_id)
        if n is None or n.state != "pending" or n.session is not sess:
            self.store.log("drop", client=fmt_addr(sess.client_addr), session_id=sess.id,
                           receiver=sess.receiver_name, payload=preview(body),
                           note=f"不属于本会话或已作废的通知下发 {notify_id[:8]}，已拦截")
            return
        if body != n.body:
            self.store.log("drop", client=fmt_addr(sess.client_addr), session_id=sess.id,
                           receiver=sess.receiver_name, payload=preview(body),
                           note=f"通知 {n.id[:8]} 下发正文与原文不一致，作为伪造拦截")
            return
        # 代理把通知原文发往所选终端，随后判「已转发」。
        self.client_transport.sendto(body, sess.client_addr)
        self.store.log("notify", client=n.client, session_id=sess.id, receiver=n.receiver,
                       payload=preview(body), note=f"通知 {n.id[:8]} 正文已原样下发到终端")
        self._finish_notify_locked(n, "forwarded", f"接收器 {n.receiver} 已确认下发")
        n.event.set()

    def _finish_notify(self, n, state, note):
        with self.lock:
            self._finish_notify_locked(n, state, note)

    def _finish_notify_locked(self, n, state, note):
        """调用方需持有 self.lock。只有仍在等待的通知才会被定论。"""
        if n.state != "pending":
            return
        n.state = state
        n.note = note
        n.updated = time.time()
        self.store.log("notify", client=n.client, session_id=n.session_id,
                       receiver=n.receiver, payload=preview(n.body),
                       note=f"通知 {n.id[:8]} {NOTIFY_STATE_LABELS[state]}：{note}")

    def cancel_notifications(self, sess, reason):
        """会话关闭时在途通知立即作废。调用方需持有 self.lock。"""
        for n in list(self.notifications.values()):
            if n.session is not sess:
                continue
            if n.state == "pending":
                n.state = "void"
                n.note = reason
                n.updated = time.time()
            if n.task is not None and not n.task.done():
                n.task.cancel()

    def snapshot_notifications(self):
        with self.lock:
            return [n.snapshot() for n in sorted(
                self.notifications.values(), key=lambda x: x.created, reverse=True)]

    # ---- 会话生命周期 ----
    def _close_session(self, sess, reason):
        """调用方需持有 self.lock。"""
        if sess.closed:
            return
        sess.closed = True
        sess.state = "closed"
        if self.sessions.get(sess.client_addr) is sess:
            del self.sessions[sess.client_addr]
        transport, sess.transport = sess.transport, None
        port, sess.upstream_port = sess.upstream_port, None
        if transport is not None:
            transport.close()  # 迟到的回包到此端口将被系统丢弃
        if port is not None:
            self.ports.release(port)  # 进入冷却期，冷却内不再分配
        self.cancel_notifications(sess, f"会话关闭（{reason}），在途通知作废")
        self.store.log("event", client=fmt_addr(sess.client_addr), session_id=sess.id,
                       receiver=sess.receiver_name, note=f"会话关闭（{reason}）")

    def close_session(self, sess, reason):
        with self.lock:
            self._close_session(sess, reason)

    async def _sweeper(self):
        while True:
            await asyncio.sleep(0.25)
            now = time.monotonic()
            with self.lock:
                expired = [s for s in self.sessions.values()
                           if not s.closed and now - s.last_activity > SESSION_IDLE_TIMEOUT]
                for sess in expired:
                    self._close_session(sess, "idle-timeout")

    def snapshot_sessions(self):
        now = time.monotonic()
        with self.lock:
            sims = {("127.0.0.1", s["port"]): sid for sid, s in self.sim_clients.items()}
            return [
                {
                    "id": s.id,
                    "token": s.token,
                    "client": fmt_addr(s.client_addr),
                    "receiver": s.receiver_name or "?",
                    "upstream_port": s.upstream_port,
                    "state": s.state,
                    "idle": round(now - s.last_activity, 1),
                    "age": round(now - s.created, 1),
                    "sim_id": sims.get(s.client_addr),
                }
                for s in sorted(self.sessions.values(), key=lambda x: x.id)
            ]

    # ---- 试传区：本地模拟终端 ----
    # 模拟终端绑定固定本地端口的 UDP 套接字，按固定间隔向代理发空报文保活，
    # 使会话不过期；它自己不发通知，通知由接收器沿同一上游通道主动下发到它。
    def start_sim(self, port=None):
        fut = asyncio.run_coroutine_threadsafe(self._start_sim(port), self.loop)
        return fut.result(timeout=5)

    async def _start_sim(self, port):
        sim_id = uuid.uuid4().hex[:12]
        sim = {"id": sim_id, "transport": None, "port": None,
               "received": collections.deque(maxlen=SIM_KEEP),
               "task": None, "active": True, "next_seq": 1}
        transport, _ = await self.loop.create_datagram_endpoint(
            lambda: SimProtocol(self, sim), local_addr=("127.0.0.1", port or 0)
        )
        sim["transport"] = transport
        sim["port"] = transport.get_extra_info("sockname")[1]
        with self.lock:
            self.sim_clients[sim_id] = sim
        sim["task"] = self.loop.create_task(self._sim_loop(sim))
        return {"id": sim_id, "client": f"127.0.0.1:{sim['port']}"}

    async def _sim_loop(self, sim):
        while True:
            try:
                # 保活帧维持会话；接收器不处理它，代理不记录它。
                sim["transport"].sendto(SIM_KEEPALIVE, ("127.0.0.1", UDP_LISTEN_PORT))
            except OSError:
                pass
            await asyncio.sleep(SIM_INTERVAL)

    def stop_sim(self, sim_id):
        fut = asyncio.run_coroutine_threadsafe(self._stop_sim(sim_id), self.loop)
        return fut.result(timeout=5)

    async def _stop_sim(self, sim_id):
        with self.lock:
            sim = self.sim_clients.pop(sim_id, None)
        if sim is None:
            return False
        if sim["task"] is not None:
            sim["task"].cancel()
        transport, sim["transport"] = sim["transport"], None
        if transport is not None:
            transport.close()
        return True

    def on_sim_datagram(self, sim, data, addr):
        """模拟终端实收的 UDP 内容（保活回包为空，不展示）。"""
        if not data:
            return
        with self.lock:
            sim["received"].appendleft({
                "ts": fmt_ts(time.time()),
                "raw": preview(data),
                "len": len(data),
            })

    def sim_snapshot(self):
        with self.lock:
            return [
                {"id": sim["id"], "client": f"127.0.0.1:{sim['port']}",
                 "received": list(sim["received"])}
                for sim in self.sim_clients.values()
            ]


# ---------------- Flask 网页 ----------------
store = Store(DB_PATH)
state = ProxyState(store)
app = Flask(__name__)
app.secret_key = os.urandom(16)

_last_test = {}
_last_test_lock = threading.Lock()

DIRECTION_LABELS = {
    "c2r": "客户端→接收器",
    "r2c": "接收器→客户端",
    "event": "事件",
    "drop": "丢弃",
    "notify": "检修通知",
}


def _format_message(m):
    m = dict(m)
    m["ts"] = fmt_ts(m["ts"])
    m["direction"] = DIRECTION_LABELS.get(m["direction"], m["direction"])
    return m


@app.get("/")
def index():
    with _last_test_lock:
        lt = dict(_last_test) if _last_test else None
    return render_template(
        "index.html",
        target=store.get_target(),
        receivers={k: f"{h}:{p}" for k, (h, p) in RECEIVERS.items()},
        idle_timeout=SESSION_IDLE_TIMEOUT,
        udp_listen_port=UDP_LISTEN_PORT,
        last_test=lt,
        boot_id=BOOT_ID,
        confirm_timeout=NOTIFY_CONFIRM_TIMEOUT,
        notify_max_bytes=NOTIFY_MAX_BYTES,
        sim_interval=SIM_INTERVAL,
    )


@app.get("/api/state")
def api_state():
    with _last_test_lock:
        lt = dict(_last_test) if _last_test else None
    return jsonify({
        "target": store.get_target(),
        "receivers": {k: f"{h}:{p}" for k, (h, p) in RECEIVERS.items()},
        "idle_timeout": SESSION_IDLE_TIMEOUT,
        "boot_id": BOOT_ID,
        "confirm_timeout": NOTIFY_CONFIRM_TIMEOUT,
        "sessions": state.snapshot_sessions(),
        "sim": state.sim_snapshot(),
        "notifications": state.snapshot_notifications(),
        "messages": [_format_message(m) for m in store.recent_messages(100)],
        "last_test": lt,
    })


@app.post("/switch")
def switch():
    target = request.form.get("target", "")
    try:
        store.set_target(target)
        store.log("event", note=f"网页切换目标为接收器 {target}")
        flash(f"已切换到接收器 {target}。新会话走 {target}，旧会话继续走原接收器直至过期。", "ok")
    except Exception as exc:
        flash(f"切换保存失败，保留原目标 {store.get_target()}。原因：{exc}", "error")
    return redirect(url_for("index"))


@app.post("/test")
def test():
    global _last_test
    result = run_test(
        payload=request.form.get("payload", "PING"),
        delay_s=request.form.get("delay", "").strip(),
        client_port_s=request.form.get("client_port", "").strip(),
        wait_s=request.form.get("wait", "10").strip(),
    )
    with _last_test_lock:
        _last_test = result
    return redirect(url_for("index"))


@app.post("/notify")
def notify():
    """值班员选一条活动会话，填通知正文；由接收器沿该会话原上游通道主动下发。"""
    boot_id = request.form.get("boot_id", "")
    session_id = request.form.get("session_id", "")
    token = request.form.get("session_token", "")
    body = request.form.get("body", "")
    if boot_id != BOOT_ID:
        flash("页面来自代理重启之前，已失效。请刷新页面后重新选择会话。", "error")
        return redirect(url_for("index"))
    if not body.strip():
        flash("通知正文不能为空。", "error")
        return redirect(url_for("index"))
    raw = body.encode()
    if len(raw) > NOTIFY_MAX_BYTES:
        flash(f"通知正文过长（{len(raw)}B），上限 {NOTIFY_MAX_BYTES}B。", "error")
        return redirect(url_for("index"))
    try:
        sid = int(session_id)
    except (TypeError, ValueError):
        flash("请选择一条活动会话。", "error")
        return redirect(url_for("index"))
    try:
        res = state.notify_sync(sid, token, raw)
    except Exception as exc:
        flash(f"通知下发异常：{exc}", "error")
        return redirect(url_for("index"))
    if not res.get("ok"):
        flash(res.get("error", "通知未发出"), "error")
        return redirect(url_for("index"))
    n = res["notification"]
    if n["state"] == "forwarded":
        flash(f"通知 {n['id'][:8]} 已转发（接收器 {n['receiver']} 已确认下发）。", "ok")
    else:
        flash(f"通知 {n['id'][:8]} {n['state_label']}：{n['note']}。该通知已作废。", "error")
    return redirect(url_for("index"))


@app.post("/api/sim/start")
def sim_start():
    data = request.get_json(silent=True) or request.form
    port = str(data.get("port", "") or "").strip()
    try:
        port = int(port) if port else None
    except ValueError:
        return jsonify({"ok": False, "error": "端口无效"}), 400
    try:
        sim = state.start_sim(port)
    except Exception as exc:
        return jsonify({"ok": False, "error": f"启动模拟终端失败：{exc}"}), 400
    return jsonify({"ok": True, "sim": sim})


@app.post("/api/sim/stop")
def sim_stop():
    data = request.get_json(silent=True) or request.form
    return jsonify({"ok": state.stop_sim(str(data.get("sim_id", "")))})


@app.post("/api/notify")
def api_notify():
    """JSON 版：返回通知结论，便于脚本与页面即时展示。"""
    data = request.get_json(silent=True) or request.form
    if data.get("boot_id", "") != BOOT_ID:
        return jsonify({"ok": False, "code": "stale",
                        "error": "页面来自代理重启之前，已失效，请刷新后重选"}), 409
    body = (data.get("body") or "").encode()
    try:
        sid = int(data.get("session_id", ""))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "请选择一条活动会话"}), 400
    if not body.strip():
        return jsonify({"ok": False, "error": "通知正文不能为空"}), 400
    if len(body) > NOTIFY_MAX_BYTES:
        return jsonify({"ok": False, "error": "通知正文过长"}), 400
    res = state.notify_sync(sid, data.get("session_token", ""), body)
    return jsonify(res), (200 if res.get("ok") else 409)


def run_test(payload, delay_s, client_port_s, wait_s):
    """从网页后端经代理发一条试传报文并等待回包。"""
    try:
        wait = min(max(float(wait_s), 0.5), 60.0)
    except ValueError:
        wait = 10.0
    wire = payload
    try:
        delay = float(delay_s)
        if delay > 0:
            wire = f"DELAY:{delay}:{payload}"  # 接收器识别的延迟回包指令
    except ValueError:
        pass
    data = wire.encode()
    result = {"time": fmt_ts(time.time()), "payload": wire, "ok": False,
              "reply": "", "error": "", "rtt": None, "client": "", "receiver": None}
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if client_port_s:
            sock.bind(("0.0.0.0", int(client_port_s)))
        sock.settimeout(wait)
        sock.connect(("127.0.0.1", UDP_LISTEN_PORT))
        result["client"] = fmt_addr(sock.getsockname())
        t0 = time.monotonic()
        sock.send(data)
        try:
            reply = sock.recv(65535)
            result["ok"] = True
            result["rtt"] = round(time.monotonic() - t0, 3)
            result["reply"] = preview(reply)
        except socket.timeout:
            result["error"] = f"等待回包超时（{wait}s）"
    except Exception as exc:
        result["error"] = f"发送失败：{exc}"
    finally:
        sock.close()
    time.sleep(0.05)  # 等代理把日志落库
    if result["client"]:
        result["receiver"] = store.latest_receiver_for_client(result["client"])
    return result


# ---------------- 启动：asyncio 线程 + Flask 主线程 ----------------
def _run_loop():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    state.loop = loop
    loop.run_until_complete(state.start())
    loop.run_forever()


def main():
    t = threading.Thread(target=_run_loop, name="udp-proxy-loop", daemon=True)
    t.start()
    print(f"[proxy] 操作网页 http://{HTTP_HOST}:{HTTP_PORT}", flush=True)
    app.run(host=HTTP_HOST, port=HTTP_PORT, threaded=True, use_reloader=False)


if __name__ == "__main__":
    main()
