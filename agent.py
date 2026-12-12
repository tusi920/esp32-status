import time, json, sys, io, machine, gc, os
from umqtt.simple import MQTTClient
import mqcfg

_state = {"c": None, "online": False}

# 2026-12-06 加固：公网 broker 每隔一阵会 OSError(113) 断线，
# 一晚上十几次，其中 3 次板子直接在重连时崩掉（reset_cause=2/3）。
# 改动：
#   1. 断线时先把旧 socket 显式关掉再重连（避免半死连接越堆越多）
#   2. 重连前 gc.collect()，失败后指数退避（5s→30s），别在抖动瞬间猛建连
#   3. 断线/重连/看门狗重启都写日志，事后能查清到底哪一步把它带走的
#   4. 主循环每 60 秒 gc.collect() 一次，压住堆碎片

_fails = 0          # 连续失败次数，用来算退避
_nloop = 0          # 主循环计数，用来定期 gc


def _blog(msg):
    """MQTT 连接事件写 flash，掉线原因才能事后查"""
    try:
        import sdlog
        sdlog.log_flash("MQTT", msg)
    except Exception:
        pass


def _close(c):
    """把一条 MQTT 连接彻底关干净。

    只调 disconnect() 有时会把半死的 socket 留在 lwip 里，
    越积越多就可能在下一次断线时把板子带崩，所以这里连 sock 一起关。
    """
    if c is None:
        return
    try:
        if c.sock is not None:
            c.sock.close()
    except Exception:
        pass
    try:
        c.disconnect()
    except Exception:
        pass
    try:
        c.sock = None
    except Exception:
        pass


def _send(c, oid, ok, out=""):
    try:
        c.publish(mqcfg.C_RESP, json.dumps({"id": oid, "ok": ok, "out": out}).encode(), qos=0)
    except Exception:
        pass


def _status():
    import network
    w = network.WLAN(network.STA_IF)
    return "up_s=%d ip=%s rssi=%s mem=%d" % (
        time.ticks_ms() // 1000, w.ifconfig()[0], w.status("rssi"), gc.mem_free())


def _handle(c, msg):
    try:
        m = json.loads(msg)
    except Exception:
        return
    oid = m.get("id", 0)
    cmd = m.get("cmd", "")
    # 只读命令用公开 token；eval/reboot 必须 admin token
    if cmd in ("ping", "status"):
        if m.get("t") != mqcfg.TOKEN:
            return
    else:
        if m.get("t") != mqcfg.ADMIN:
            _send(c, oid, False, "readonly: '%s' needs admin token" % cmd)
            return
    try:
        if cmd == "ping":
            _send(c, oid, True, "pong")
        elif cmd == "status":
            _send(c, oid, True, _status())
        elif cmd == "eval":
            code = m.get("code", "")
            buf = []
            g = {"print": lambda *a, **k: buf.append(" ".join(str(x) for x in a))}
            try:
                val = eval(compile(code, "<mqtt>", "eval"), g)
                _send(c, oid, True, repr(val))
            except SyntaxError:
                exec(compile(code, "<mqtt>", "exec"), g)
                _send(c, oid, True, "\n".join(buf))
            except Exception:
                exec(compile(code, "<mqtt>", "exec"), g)
                _send(c, oid, True, "\n".join(buf))
        elif cmd == "reboot":
            _send(c, oid, True, "rebooting")
            time.sleep(0.5)
            _blog("reset by mqtt reboot cmd")
            machine.reset()
        else:
            _send(c, oid, False, "unknown cmd: " + str(cmd))
    except Exception as e:
        _send(c, oid, False, "error: " + repr(e))


def _connect():
    gc.collect()
    for host, port, tls in mqcfg.BROKERS:
        c = None
        try:
            c = MQTTClient(
                mqcfg.CLIENT_ID,
                host,
                port=port,
                ssl=tls,
                ssl_params={"server_hostname": host},
                keepalive=60,
            )
            c.connect()
            try:
                c.sock.settimeout(10)
            except Exception:
                pass
            print("connected to", host)
            _blog("up %s:%d tls=%s free=%d" % (host, port, tls, gc.mem_free()))
            return c
        except Exception as e:
            print("broker fail", host, repr(e))
            _blog("fail %s:%d %s" % (host, port, repr(e)))
            _close(c)
            gc.collect()
            time.sleep(2)
    return None


def _watchdog():
    import network
    down = 0
    while True:
        time.sleep(30)
        try:
            if _state.get("online"):
                down = 0
                continue
            w = network.WLAN(network.STA_IF)
            if not w.isconnected():
                down = 0
                continue
            down += 1
            if down >= 8:
                print("watchdog: MQTT 卡死，重启")
                # 重启前先落盘：下次能在日志里看到这是看门狗干的，
                # 而不是又出现一个来路不明的 reset_cause=2
                _blog("WATCHDOG reset: mqtt down %d checks, free=%d"
                      % (down, gc.mem_free()))
                time.sleep(0.2)
                machine.reset()
        except Exception:
            pass


class _FakeThread:
    def __init__(self, fn):
        fn()


def run():
    global _fails, _nloop
    try:
        import _thread
        _thread.stack_size(16384)
        _thread.start_new_thread(_watchdog, ())
    except Exception:
        pass
    while True:
        # 没连上 WiFi 就别试：反正也连不出去，只会把 flash 日志刷爆
        # （学校/外面只有移动数据时，板子会长时间没有 WiFi）
        try:
            import network
            if not network.WLAN(network.STA_IF).isconnected():
                time.sleep(10)
                continue
        except Exception:
            pass
        c = _connect()
        if c is None:
            time.sleep(10)
            continue
        try:
            c.set_callback(lambda t, msg: _handle(c, msg))
            c.subscribe(mqcfg.C_CMD)
            c.publish(mqcfg.C_STATUS, b"online", retain=True)
            _state["c"] = c
            _state["online"] = True
            _fails = 0
            print("MQTT online")
            _blog("online ok")
            # 必须主动发 PINGREQ：broker 在 1.5×keepalive(90s) 内收不到任何包
            # 就会单方面断开。以前不发，所以每 90~150 秒被踢一次。
            _last_ping = time.ticks_ms()
            while True:
                c.check_msg()
                if time.ticks_diff(time.ticks_ms(), _last_ping) > 25000:
                    c.ping()
                    _last_ping = time.ticks_ms()
                _nloop += 1
                if _nloop >= 300:          # 300×0.2s = 60 秒
                    _nloop = 0
                    gc.collect()
                time.sleep(0.2)
        except Exception as e:
            _state["online"] = False
            _state["c"] = None
            print("MQTT loop err", repr(e))
            _fails += 1
            backoff = 5 * _fails
            if backoff > 30:
                backoff = 30
            _blog("drop #%d %s free=%d sleep=%ds"
                  % (_fails, repr(e), gc.mem_free(), backoff))
            _close(c)
            gc.collect()
            time.sleep(backoff)
