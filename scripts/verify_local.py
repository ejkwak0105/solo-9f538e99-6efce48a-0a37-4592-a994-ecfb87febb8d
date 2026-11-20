#!/usr/bin/env python3
"""本地端到端验证：不依赖 Docker，直接以子进程启动两个接收器和代理，
逐项验证需求行为。用法：python3 scripts/verify_local.py
"""

import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PROXY_PY = os.path.join(ROOT, "proxy", "app.py")
RECEIVER_PY = os.path.join(ROOT, "receiver", "receiver.py")

UDP_PORT = 19000
HTTP_PORT = 18080
BASE = f"http://127.0.0.1:{HTTP_PORT}"

_failures = []


def check(name, cond, detail=""):
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + (f"  -- {detail}" if detail and not cond else ""))
    if not cond:
        _failures.append(name)


def http_get(path):
    with urllib.request.urlopen(BASE + path, timeout=10) as r:
        return json.load(r)


def http_post(path, data):
    with urllib.request.urlopen(
        BASE + path, data=urllib.parse.urlencode(data).encode(), timeout=40
    ) as r:
        return r.status


def http_json(path, data):
    req = urllib.request.Request(
        BASE + path, data=json.dumps(data).encode(),
        headers={"Content-Type": "application/json"}, method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=40) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read() or b"{}")


def wait_http_up(timeout=20):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            http_get("/api/state")
            return True
        except Exception:
            time.sleep(0.3)
    return False


def udp_client():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.connect(("127.0.0.1", UDP_PORT))
    return s


def send_recv(sock, payload: bytes, timeout=5.0):
    sock.settimeout(timeout)
    sock.send(payload)
    return sock.recv(65535)


def log_entries(client=None, direction=None, text=None):
    msgs = http_get("/api/state")["messages"]
    out = []
    for m in msgs:
        if client and m["client"] != client:
            continue
        if direction and m["direction"] != direction:
            continue
        if text and text not in m["payload"] and text not in m["note"]:
            continue
        out.append(m)
    return out


def start_receiver(name, port, logdir, extra_env=None):
    env = dict(os.environ, RECEIVER_NAME=name, LISTEN_PORT=str(port), REPLY_DELAY="0")
    if extra_env:
        env.update(extra_env)
    log = open(os.path.join(logdir, f"receiver-{name}.log"), "w")
    return subprocess.Popen([sys.executable, RECEIVER_PY], env=env,
                            stdout=log, stderr=subprocess.STDOUT)


def start_proxy(db_path, logdir, tag, extra_env=None):
    env = dict(
        os.environ,
        UDP_LISTEN_PORT=str(UDP_PORT), HTTP_PORT=str(HTTP_PORT),
        RECEIVER_A_HOST="127.0.0.1", RECEIVER_A_PORT="19001",
        RECEIVER_B_HOST="127.0.0.1", RECEIVER_B_PORT="19002",
        SESSION_IDLE_TIMEOUT="5", DB_PATH=db_path,
        UPSTREAM_PORT_COOLDOWN="1",  # 本验证里端口只用来隔离，缩短冷却以加速用例
        SIM_INTERVAL="1",
    )
    if extra_env:
        env.update(extra_env)
    log = open(os.path.join(logdir, f"proxy-{tag}.log"), "w")
    return subprocess.Popen([sys.executable, PROXY_PY], env=env,
                            stdout=log, stderr=subprocess.STDOUT)


def session_for(client):
    for s in http_get("/api/state")["sessions"]:
        if s["client"] == client:
            return s
    return None


def notify(session, body):
    """通过 JSON 接口对指定会话发起一次检修通知。"""
    st = http_get("/api/state")
    return http_json("/api/notify", {
        "boot_id": st["boot_id"], "session_id": session["id"],
        "session_token": session["token"], "body": body,
    })


def drain(sock, seconds):
    """收集 seconds 秒内 socket 收到的所有报文。"""
    out = []
    sock.settimeout(0.1)
    end = time.time() + seconds
    while time.time() < end:
        try:
            out.append(sock.recv(65535))
        except socket.timeout:
            pass
    return out


def verify_notifications(tmp, proxy, db_path, procs):
    """检修通知：主动下发、确认语义、旧页面选择、在途通知隔离、模拟终端。"""
    print("--- 检修通知 ---")
    ensure_target("A")

    # 终端 A：开一条会话，通知应由接收器 A 沿原通道主动下发
    term = udp_client()
    client = f"127.0.0.1:{term.getsockname()[1]}"
    term.send(b"hello-a")
    term.settimeout(3)
    term.recv(65535)
    sess = session_for(client)
    check("通知前能找到活动会话", sess is not None, str(sess))

    status, data = notify(sess, "检修通知-001：请断开电源")
    n = data.get("notification") or {}
    check("通知经接收器 A 主动下发并显示已转发",
          status == 200 and data.get("ok") and n.get("state") == "forwarded", str(data))
    check("通知实际经由会话固定的接收器 A", n.get("receiver") == "A", str(n))
    got = drain(term, 1.0)
    check("终端收到通知原文（且只有一次）",
          got.count("检修通知-001：请断开电源".encode()) == 1, str(got))

    # 普通回包正文与通知相同：不能算作下一次通知
    term.send(b"same-body")
    term.settimeout(3)
    check("普通报文仍原样回包", term.recv(65535) == b"same-body")
    sess = session_for(client)
    check("普通回包未改变会话", sess is not None)
    status, data = notify(sess, "same-body")
    n2 = data.get("notification") or {}
    check("正文相同但仍有独立通知标识，判已转发",
          data.get("ok") and n2.get("state") == "forwarded", str(data))
    got = drain(term, 1.0)
    check("终端每条通知只收到一次原文",
          got.count(b"same-body") == 1, str(got))

    # 旧页面 / 过期会话的选择被拒绝
    old = dict(sess)
    status, data = http_json("/api/notify", {
        "boot_id": "0" * 32, "session_id": old["id"],
        "session_token": old["token"], "body": "旧页面",
    })
    check("旧页面（旧 boot_id）的通知被拒绝", status == 409 and not data.get("ok"), str(data))
    status, data = http_json("/api/notify", {
        "boot_id": http_get("/api/state")["boot_id"], "session_id": old["id"],
        "session_token": "0" * 32, "body": "伪造令牌",
    })
    check("伪造会话令牌的通知被拒绝", status == 409 and not data.get("ok"), str(data))

    # 会话过期后，旧页面选择不得落到同 IP:端口复用的新会话
    term.close()
    time.sleep(6)
    term = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    term.bind(("127.0.0.1", int(client.rsplit(":", 1)[1])))
    term.connect(("127.0.0.1", UDP_PORT))
    term.send(b"reborn")
    term.settimeout(3)
    term.recv(65535)
    sess2 = session_for(client)
    check("同 IP:端口重建了新会话", sess2 is not None and sess2["id"] != old["id"])
    status, data = http_json("/api/notify", {
        "boot_id": http_get("/api/state")["boot_id"], "session_id": old["id"],
        "session_token": old["token"], "body": "过期会话通知",
    })
    check("过期会话上的旧选择被拒绝", status == 409 and not data.get("ok"), str(data))
    check("新会话没收到旧页面发出的通知",
          "过期会话通知".encode() not in drain(term, 1.0))

    # 同一接收器上的两条会话互不串扰：通知只到所选终端
    print("--- 通知只到所选终端 ---")
    other = udp_client()
    other_client = f"127.0.0.1:{other.getsockname()[1]}"
    other.send(b"other-seed")
    other.settimeout(3)
    other.recv(65535)
    s_other = session_for(other_client)
    check("另一条会话就绪", s_other is not None, str(s_other))
    sess_now = session_for(client)
    status, data = notify(sess_now, "只给第一条会话")
    check("通知已转发", (data.get("notification") or {}).get("state") == "forwarded", str(data))
    check("所选终端收到通知", "只给第一条会话".encode() in drain(term, 1.0))
    check("同一接收器的另一会话未收到该通知",
          "只给第一条会话".encode() not in drain(other, 1.0))
    other.close()

    # 在途通知跨会话隔离：通知已交给接收器但尚未下发时，旧会话先过期、
    # 同 IP:端口重建新会话，迟到的下发不得落到新会话。
    print("--- 在途通知不交给复用同 IP:端口的新会话 ---")
    proxy.terminate()
    proxy.wait(timeout=10)
    procs.append(start_receiver("slow", 19003, tmp, {"NOTIFY_DELAY": "2"}))
    tight = start_proxy(db_path, tmp, "tight", extra_env={
        "RECEIVER_A_PORT": "19003",
        "SESSION_IDLE_TIMEOUT": "1",      # 会话先于通知下发过期
        "NOTIFY_CONFIRM_TIMEOUT": "3",
    })
    procs.append(tight)
    check("在途场景代理已启动", wait_http_up())
    stale = udp_client()
    stale_client = f"127.0.0.1:{stale.getsockname()[1]}"
    stale.send(b"stale-seed")
    stale.settimeout(3)
    stale.recv(65535)
    s5 = session_for(stale_client)
    check("在途场景旧会话就绪", s5 is not None, str(s5))
    threading.Thread(target=notify, args=(s5, "在途旧通知"), daemon=True).start()
    stale.close()
    time.sleep(1.6)  # 会话 1s 后过期，接收器 2s 才下发
    reborn = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    reborn.bind(("127.0.0.1", int(stale_client.rsplit(":", 1)[1])))
    reborn.connect(("127.0.0.1", UDP_PORT))
    reborn.send(b"reborn2")
    check("同端口新会话建立", b"reborn2" in drain(reborn, 1.0))
    time.sleep(1.5)  # 等接收器迟到的下发
    check("在途通知未落到复用端口的旧会话上",
          "在途旧通知".encode() not in drain(reborn, 1.0))
    check("新会话仍可正常收发", send_recv(reborn, b"reborn3") == b"reborn3")
    tight.terminate()
    tight.wait(timeout=10)

    # 接收器失联：通知 3 秒内无确认 -> 未确认且作废
    print("--- 接收器失联：未确认并作废 ---")
    proxy.terminate()
    proxy.wait(timeout=10)
    dead = start_proxy(db_path, tmp, "dead", extra_env={
        "RECEIVER_A_HOST": "127.0.0.1", "RECEIVER_A_PORT": "19999",
    })
    procs.append(dead)
    check("失联场景代理已启动", wait_http_up())
    term3 = udp_client()
    client3 = f"127.0.0.1:{term3.getsockname()[1]}"
    term3.send(b"seed")
    time.sleep(0.3)
    s3 = session_for(client3)
    check("失联场景会话建立", s3 is not None, str(s3))
    t0 = time.time()
    status, data = notify(s3, "失联通知")
    elapsed = time.time() - t0
    n3 = data.get("notification") or {}
    check("接收器失联时显示未确认",
          data.get("ok") and n3.get("state") == "unconfirmed", str(data))
    check("等待约 3 秒后判未确认", 2.5 <= elapsed <= 4.5, f"{elapsed:.2f}s")
    check("未转发的通知随即作废（无回包可下发）",
          not drain(term3, 0.5))
    time.sleep(0.3)
    e = log_entries(client3, "检修通知", "失联通知")
    check("日志记录未确认", any("未确认" in m["note"] for m in e), str(e))

    # 模拟终端：启动后保持会话，接收通知并显示实收内容
    print("--- 试传区模拟终端 ---")
    # 先恢复到接收器可用的正常代理
    dead.terminate()
    dead.wait(timeout=10)
    healthy = start_proxy(db_path, tmp, "healthy")
    procs.append(healthy)
    check("恢复正常代理", wait_http_up())
    status, sim = http_json("/api/sim/start", {})
    check("模拟终端启动接口可用", status == 200 and sim.get("ok"), str(sim))
    time.sleep(2.5)  # 等保活与建会话
    sims = http_get("/api/state")["sim"]
    check("模拟终端在列表中", len(sims) == 1, str(sims))
    sim_client = sims[0]["client"]
    s4 = session_for(sim_client)
    check("模拟终端拥有活动会话（保活生效）", s4 is not None, str(s4))
    status, data = notify(s4, "模拟终端通知-xyz")
    n4 = data.get("notification") or {}
    check("对模拟终端的通知判已转发",
          data.get("ok") and n4.get("state") == "forwarded", str(data))
    time.sleep(0.5)
    sims = http_get("/api/state")["sim"]
    raws = [r["raw"] for r in sims[0]["received"]]
    check("模拟终端显示实收的 UDP 内容", "模拟终端通知-xyz" in raws, str(raws))
    check("实收内容中不含内部通知标识",
          all("NOTIFY-" not in r for r in raws), str(raws))


def ensure_target(target):
    if http_get("/api/state")["target"] != target:
        http_post("/switch", {"target": target})


def main():
    tmp = tempfile.mkdtemp(prefix="proxy-verify-")
    db_path = os.path.join(tmp, "proxy.db")
    procs = [start_receiver("A", 19001, tmp), start_receiver("B", 19002, tmp)]
    proxy = start_proxy(db_path, tmp, "run1")
    procs.append(proxy)
    try:
        if not wait_http_up():
            check("代理启动", False, f"日志见 {tmp}")
            return 1
        print(f"--- 环境就绪（日志目录 {tmp}）---")

        # 1. 初始目标为 A，报文原样往返
        st = http_get("/api/state")
        check("初始目标为 A", st["target"] == "A")
        c1 = udp_client()
        client1 = f"127.0.0.1:{c1.getsockname()[1]}"
        m1 = b"m1-hello"
        check("报文原样回传", send_recv(c1, m1) == m1)
        time.sleep(0.2)
        e = log_entries(client1, "客户端→接收器", "m1-hello")
        check("m1 实际去向为接收器 A", e and e[0]["receiver"] == "A", str(e))

        # 2. 二进制原样透传
        blob = bytes(range(256))
        check("二进制报文原样透传", send_recv(c1, blob) == blob)

        # 3. 网页切换目标到 B
        http_post("/switch", {"target": "B"})
        check("切换后当前目标为 B", http_get("/api/state")["target"] == "B")

        # 4. 旧会话（空闲超时内）仍走原接收器 A
        m2 = b"m2-stick"
        check("旧会话报文仍有回包", send_recv(c1, m2) == m2)
        time.sleep(0.2)
        e = log_entries(client1, "客户端→接收器", "m2-stick")
        check("切换后旧会话继续走接收器 A", e and e[0]["receiver"] == "A", str(e))

        # 5. 空闲 5 秒过期后，同 IP:端口 重建会话走新接收器 B
        print("--- 等待 6 秒让会话空闲过期 ---")
        time.sleep(6)
        m3 = b"m3-newsession"
        check("新会话报文有回包", send_recv(c1, m3) == m3)
        time.sleep(0.2)
        e = log_entries(client1, "客户端→接收器", "m3-newsession")
        check("过期重建的新会话走接收器 B", e and e[0]["receiver"] == "B", str(e))

        # 6. 旧会话迟到的回包：同 IP:端口 重建会话也收不到
        c2 = udp_client()
        client2 = f"127.0.0.1:{c2.getsockname()[1]}"
        t0 = time.time()
        c2.send(b"DELAY:7:late1")          # 接收器 7 秒后才回包；会话 5 秒即过期
        time.sleep(6 - (time.time() - t0))  # 等到会话过期之后
        check("过期后新会话报文有回包", send_recv(c2, b"ping2", timeout=3) == b"ping2")
        # 旧回包在 t0+7 到达，等到 t0+9 确认没有迟到回包送进来
        got_late = False
        c2.settimeout(0.2)
        while time.time() - t0 < 9:
            try:
                if b"late1" in c2.recv(65535):
                    got_late = True
            except socket.timeout:
                pass
        check("旧会话迟到的回包未送达重建的会话", not got_late)
        time.sleep(0.3)
        e = log_entries(client2, "接收器→客户端", "late1")
        check("日志中无 late1 的回包下发记录", not e, str(e))

        # 7. 网页试传报文
        http_post("/test", {"payload": "webtest1", "wait": "5", "delay": "0",
                            "client_port": ""})
        time.sleep(0.2)
        lt = http_get("/api/state")["last_test"]
        check("网页试传成功且回包一致",
              lt and lt["ok"] and lt["reply"] == "webtest1", str(lt))
        check("网页试传显示实际去向为 B", lt and lt["receiver"] == "B", str(lt))

        # 8. 重启：目标保留、会话清空
        c3 = udp_client()
        c3.send(b"before-restart")
        c3.settimeout(3)
        c3.recv(65535)
        proxy.terminate()
        proxy.wait(timeout=10)
        proxy = start_proxy(db_path, tmp, "run2")
        procs.append(proxy)
        check("代理重启后恢复", wait_http_up())
        st = http_get("/api/state")
        check("重启后目标保留为 B", st["target"] == "B")
        check("重启后会话已清空", st["sessions"] == [])
        c3.send(b"after-restart")  # 旧会话若未清空仍在 5 秒空闲窗口内
        c3.settimeout(3)
        c3.recv(65535)
        time.sleep(0.2)
        e = log_entries(f"127.0.0.1:{c3.getsockname()[1]}", "事件", "会话建立")
        check("重启后同客户端重建了全新会话", len(e) >= 1, str(e))

        # 9. 切换保存失败时保留原目标（进程内模拟数据库故障）
        sys.path.insert(0, os.path.join(ROOT, "proxy"))
        os.environ["DB_PATH"] = os.path.join(tmp, "other.db")
        import importlib
        import app as proxy_app
        importlib.reload(proxy_app)
        s = proxy_app.Store(os.path.join(tmp, "t.db"))
        s.set_target("B")
        s._conn.close()  # 模拟存储故障
        failed = False
        try:
            s.set_target("A")
        except Exception:
            failed = True
        check("保存失败时切换报错且保留原目标", failed and s.get_target() == "B")

        verify_notifications(tmp, proxy, db_path, procs)

    finally:
        for p in procs:
            try:
                p.terminate()
            except Exception:
                pass
        for p in procs:
            try:
                p.wait(timeout=5)
            except Exception:
                p.kill()

    print("---")
    if _failures:
        print(f"共 {len(_failures)} 项失败: {_failures}")
        return 1
    print("全部验证通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
