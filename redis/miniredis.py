"""MiniRedis — a small, single-threaded Redis clone.

selectors event loop + RESP + strings/lists/hashes/sets/zsets + expiry
+ MULTI/EXEC + pub/sub + AOF (rewrite, torn-tail recovery) + AUTH + LRU.
"""
import argparse
import fnmatch
import os
import selectors
import socket
import sys
import time
from collections import OrderedDict

WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value"


def now_ms():
    return time.time() * 1000.0


class CommandError(Exception):
    pass


def err(msg):
    raise CommandError(msg)


# ------------------------- RESP codec -------------------------

class ProtocolError(Exception):
    pass


class _Incomplete(Exception):
    pass


def _parse(buf, pos):
    end = buf.find(b"\r\n", pos)
    if end < 0:
        raise _Incomplete
    tag, body = buf[pos:pos + 1], buf[pos + 1:end]
    pos = end + 2
    if tag == b"$":
        n = int(body)
        if n == -1:
            return None, pos
        if len(buf) < pos + n + 2:
            raise _Incomplete
        return buf[pos:pos + n], pos + n + 2
    if tag == b"*":
        n = int(body)
        if n < 0:
            return None, pos
        items = []
        for _ in range(n):
            item, pos = _parse(buf, pos)
            items.append(item)
        return items, pos
    raise ProtocolError("expected bulk string or array, got %r" % tag)


def parse_resp(buf, pos=0):
    """(value, new_pos); (None, pos) means 'need more bytes'."""
    try:
        return _parse(buf, pos)
    except _Incomplete:
        return None, pos
    except ValueError:
        raise ProtocolError("bad length prefix")


def enc_simple(s): return b"+" + s.encode() + b"\r\n"
def enc_error(s):  return b"-" + s.encode() + b"\r\n"
def enc_int(n):    return b":%d\r\n" % n


def enc_bulk(b):
    if b is None:
        return b"$-1\r\n"
    if isinstance(b, str):
        b = b.encode()
    return b"$%d\r\n" % len(b) + b + b"\r\n"


def enc_array(parts):
    if parts is None:
        return b"*-1\r\n"
    return b"*%d\r\n" % len(parts) + b"".join(parts)


OK = enc_simple("OK")
QUEUED = enc_simple("QUEUED")
NIL = enc_bulk(None)


def enc_command(args):
    parts = [b"*%d\r\n" % len(args)]
    for a in args:
        b = a if isinstance(a, bytes) else str(a).encode()
        parts.append(b"$%d\r\n" % len(b) + b + b"\r\n")
    return b"".join(parts)


def fmt_score(x):
    s = repr(float(x))
    return s[:-2] if s.endswith(".0") else s   # 90.0 -> "90", 1.5 -> "1.5"


# ------------------------- keyspace -------------------------

class ZSet(dict):
    """member -> float score. Real Redis uses a skiplist + hash."""


class DB:
    def __init__(self, maxkeys=0):
        self.data = {}
        self.expires = {}          # key -> absolute deadline in ms
        self.lru = OrderedDict()   # least-recently-used first
        self.maxkeys = maxkeys

    def delete(self, k):
        self.expires.pop(k, None)
        self.lru.pop(k, None)
        return self.data.pop(k, None) is not None

    def lookup(self, k):
        """Lazy expiry + LRU touch on every access."""
        d = self.expires.get(k)
        if d is not None and d <= now_ms():
            self.delete(k)
            return None
        v = self.data.get(k)
        if v is not None:
            self.lru.move_to_end(k)
        return v

    def put(self, k, v):
        self.data[k] = v
        self.lru[k] = None
        self.lru.move_to_end(k)
        while self.maxkeys and len(self.data) > self.maxkeys:
            old, _ = self.lru.popitem(last=False)   # evict LRU
            self.data.pop(old, None)
            self.expires.pop(old, None)

    def typed(self, k, typ):
        v = self.lookup(k)
        if v is not None and type(v) is not typ:
            err(WRONGTYPE)
        return v

    def dump_records(self):
        """Snapshot live keys as plain commands (used by REWRITEAOF)."""
        for k in list(self.data):
            v = self.lookup(k)
            if v is None:
                continue
            if type(v) is bytes:
                yield [b"SET", k, v]
            elif type(v) is list:
                yield [b"RPUSH", k, *v]
            elif type(v) is dict:
                yield [b"HSET", k, *(x for pair in v.items() for x in pair)]
            elif type(v) is set:
                yield [b"SADD", k, *v]
            else:
                rec = [b"ZADD", k]
                for m, s in v.items():
                    rec.extend((fmt_score(s), m))
                yield rec
            if k in self.expires:
                yield [b"PEXPIREAT", k, int(self.expires[k])]


# ------------------------- AOF -------------------------

class AOF:
    def __init__(self, path):
        self.path = path
        self.f = open(path, "ab")

    def append(self, *records):
        for args in records:
            self.f.write(enc_command(args))
        self.f.flush()  # survives process kill; add os.fsync for power-loss safety

    def rewrite(self, db):
        tmp = self.path + ".tmp"
        with open(tmp, "wb") as f:
            for rec in db.dump_records():
                f.write(enc_command(rec))
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)   # atomic swap
        self.f.close()
        self.f = open(self.path, "ab")


# ------------------------- connection -------------------------

class Conn:
    def __init__(self, sock, authed):
        self.sock = sock
        self.authed = authed
        self.inbuf = b""
        self.outbuf = b""
        self.multi = None        # None = outside MULTI; list = queued commands
        self.txn_error = False
        self.channels = set()
        self.closed = False


# ------------------------- server -------------------------

class Server:
    def __init__(self, port=6399, aof=None, requirepass=None, maxkeys=0):
        self.port = port
        self.db = DB(maxkeys)
        self.requirepass = requirepass
        self.channels = {}                       # channel -> set of Conn
        self.aof = AOF(aof) if aof else None
        self.commands = {                        # name: (handler, min_args, is_write)
            b"PING":        (self.cmd_ping, 1, False),
            b"AUTH":        (self.cmd_auth, 2, False),
            b"SET":         (self.cmd_set, 3, True),
            b"GET":         (self.cmd_get, 2, False),
            b"INCR":        (self.cmd_incr, 2, True),
            b"DECR":        (self.cmd_decr, 2, True),
            b"INCRBY":      (self.cmd_incrby, 3, True),
            b"DECRBY":      (self.cmd_decrby, 3, True),
            b"DEL":         (self.cmd_del, 2, True),
            b"EXISTS":      (self.cmd_exists, 2, False),
            b"KEYS":        (self.cmd_keys, 2, False),
            b"TTL":         (self.cmd_ttl, 2, False),
            b"PTTL":        (self.cmd_pttl, 2, False),
            b"EXPIRE":      (self.cmd_expire, 3, True),
            b"PEXPIRE":     (self.cmd_pexpire, 3, True),
            b"EXPIREAT":    (self.cmd_expireat, 3, True),
            b"PEXPIREAT":   (self.cmd_pexpireat, 3, True),
            b"PERSIST":     (self.cmd_persist, 2, True),
            b"FLUSHALL":    (self.cmd_flushall, 1, True),
            b"DBSIZE":      (self.cmd_dbsize, 1, False),
            b"RPUSH":       (self.cmd_rpush, 3, True),
            b"LPUSH":       (self.cmd_lpush, 3, True),
            b"LPOP":        (self.cmd_lpop, 2, True),
            b"RPOP":        (self.cmd_rpop, 2, True),
            b"LRANGE":      (self.cmd_lrange, 4, False),
            b"LLEN":        (self.cmd_llen, 2, False),
            b"HSET":        (self.cmd_hset, 4, True),
            b"HGET":        (self.cmd_hget, 3, False),
            b"HGETALL":     (self.cmd_hgetall, 2, False),
            b"HDEL":        (self.cmd_hdel, 3, True),
            b"HLEN":        (self.cmd_hlen, 2, False),
            b"SADD":        (self.cmd_sadd, 3, True),
            b"SMEMBERS":    (self.cmd_smembers, 2, False),
            b"SREM":        (self.cmd_srem, 3, True),
            b"SCARD":       (self.cmd_scard, 2, False),
            b"ZADD":        (self.cmd_zadd, 4, True),
            b"ZSCORE":      (self.cmd_zscore, 3, False),
            b"ZCARD":       (self.cmd_zcard, 2, False),
            b"ZRANK":       (self.cmd_zrank, 3, False),
            b"ZREVRANK":    (self.cmd_zrevrank, 3, False),
            b"ZRANGE":      (self.cmd_zrange, 4, False),
            b"ZREVRANGE":   (self.cmd_zrevrange, 4, False),
            b"ZREM":        (self.cmd_zrem, 3, True),
            b"MULTI":       (self.cmd_multi, 1, False),
            b"EXEC":        (self.cmd_exec, 1, False),
            b"DISCARD":     (self.cmd_discard, 1, False),
            b"SUBSCRIBE":   (self.cmd_subscribe, 2, False),
            b"UNSUBSCRIBE": (self.cmd_unsubscribe, 1, False),
            b"PUBLISH":     (self.cmd_publish, 3, False),
            b"REWRITEAOF":  (self.cmd_rewriteaof, 1, False),
        }
        self.load_aof()
        self.sel = selectors.DefaultSelector()
        ls = socket.socket()
        ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        ls.bind(("127.0.0.1", port))
        ls.listen(128)
        ls.setblocking(False)
        self.sel.register(ls, selectors.EVENT_READ, None)

    # ---- AOF recovery ----

    def load_aof(self):
        if self.aof is None or not os.path.exists(self.aof.path):
            return
        with open(self.aof.path, "rb") as f:
            buf = f.read()
        pos = 0
        while pos < len(buf):
            try:
                cmd, nxt = parse_resp(buf, pos)
            except ProtocolError:
                cmd = None
            if cmd is None:   # torn tail from a crash mid-write
                with open(self.aof.path, "r+b") as f:
                    f.truncate(pos)
                print("aof: truncated %d trailing bytes (torn write)"
                      % (len(buf) - pos), file=sys.stderr)
                break
            if isinstance(cmd, list) and cmd and all(isinstance(x, bytes) for x in cmd):
                self.dispatch(None, cmd)   # conn=None: no auth, no re-append
            pos = nxt

    # ---- command routing ----

    def handle(self, conn, args):
        if (not isinstance(args, list) or not args
                or not all(isinstance(x, bytes) for x in args)):
            return enc_error("ERR Protocol error: expected array of bulk strings")
        name = args[0].upper()
        if self.requirepass and not conn.authed and name != b"AUTH":
            return enc_error("NOAUTH Authentication required.")
        if conn.multi is not None and name not in (b"MULTI", b"EXEC", b"DISCARD"):
            spec = self.commands.get(name)
            if spec is None or len(args) < spec[1]:
                conn.txn_error = True
                return enc_error("ERR unknown command or wrong number of arguments")
            conn.multi.append(args)
            return QUEUED
        return self.dispatch(conn, args)

    def dispatch(self, conn, args):
        name = args[0].upper()
        spec = self.commands.get(name)
        if spec is None:
            return enc_error("ERR unknown command '%s'" % name.decode(errors="replace"))
        handler, minargs, write = spec
        if len(args) < minargs:
            return enc_error("ERR wrong number of arguments for '%s' command"
                             % name.decode(errors="replace"))
        try:
            reply = handler(conn, args)
        except CommandError as e:
            return enc_error(str(e))
        except (ValueError, IndexError):
            return enc_error("ERR syntax error")
        if write and self.aof is not None and conn is not None:
            self.aof.append(*self.propagate(name, args, reply))
        return reply

    def propagate(self, name, args, reply):
        """Normalize commands so replay is deterministic and clock-safe."""
        if name == b"SET":
            if reply != OK:            # NX/XX condition failed -> nothing happened
                return []
            recs = [[b"SET", args[1], args[2]]]
            if args[1] in self.db.expires:
                recs.append([b"PEXPIREAT", args[1], int(self.db.expires[args[1]])])            
                return recs
        if name in (b"EXPIRE", b"PEXPIRE", b"EXPIREAT", b"PEXPIREAT"):
            k = args[1]
            if k in self.db.expires:   # relative TTL -> absolute deadline
                return [[b"PEXPIREAT", k, int(self.db.expires[k])]]
            if k not in self.db.data:  # non-positive TTL deleted the key
                return [[b"DEL", k]]
            return []
        return [args]

    # ---- connection / server commands ----

    def cmd_ping(self, conn, args):
        return enc_simple("PONG")

    def cmd_auth(self, conn, args):
        if not self.requirepass:
            err("ERR Client sent AUTH, but no password is set")
        if args[1].decode() != self.requirepass:
            err("WRONGPASS invalid password")
        conn.authed = True
        return OK

    def cmd_flushall(self, conn, args):
        self.db.data.clear()
        self.db.expires.clear()
        self.db.lru.clear()
        return OK

    def cmd_dbsize(self, conn, args):
        for k in list(self.db.data):
            self.db.lookup(k)
        return enc_int(len(self.db.data))

    def cmd_rewriteaof(self, conn, args):
        if not self.aof:
            err("ERR no AOF configured")
        self.aof.rewrite(self.db)
        return OK

    # ---- strings ----

    def cmd_set(self, conn, args):
        k, v = args[1], args[2]
        nx = xx = False
        deadline = None
        i = 3
        while i < len(args):
            opt = args[i].upper()
            if opt == b"NX":
                nx = True
                i += 1
            elif opt == b"XX":
                xx = True
                i += 1
            elif opt in (b"EX", b"PX"):
                if i + 1 >= len(args):
                    err("ERR syntax error")
                ms = float(args[i + 1]) * (1000 if opt == b"EX" else 1)
                deadline = now_ms() + ms
                i += 2
            else:
                err("ERR syntax error")
        cur = self.db.lookup(k)
        if (nx and cur is not None) or (xx and cur is None):
            return NIL
        self.db.put(k, v)
        self.db.expires.pop(k, None)   # plain SET clears TTL (Redis semantics)
        if deadline is not None:
            self.db.expires[k] = deadline
        return OK

    def cmd_get(self, conn, args):
        return enc_bulk(self.db.typed(args[1], bytes))

    def _incrby(self, k, delta):
        cur = self.db.typed(k, bytes)
        try:
            n = int(cur) if cur is not None else 0
        except ValueError:
            err("ERR value is not an integer or out of range")
        n += delta
        self.db.put(k, str(n).encode())   # preserves existing TTL
        return enc_int(n)

    def cmd_incr(self, conn, args):   return self._incrby(args[1], 1)
    def cmd_decr(self, conn, args):   return self._incrby(args[1], -1)
    def cmd_incrby(self, conn, args): return self._incrby(args[1], int(args[2]))
    def cmd_decrby(self, conn, args): return self._incrby(args[1], -int(args[2]))

    # ---- keyspace ----

    def cmd_del(self, conn, args):
        return enc_int(sum(self.db.delete(k) for k in args[1:]))

    def cmd_exists(self, conn, args):
        return enc_int(sum(self.db.lookup(k) is not None for k in args[1:]))

    def cmd_keys(self, conn, args):
        out = []
        for k in list(self.db.data):
            if self.db.lookup(k) is not None and fnmatch.fnmatchcase(k, args[1]):
                out.append(enc_bulk(k))
        return enc_array(out)

    def _ttl_ms(self, k):
        if self.db.lookup(k) is None:
            return -2
        if k not in self.db.expires:
            return -1
        return max(0, int(self.db.expires[k] - now_ms()))

    def cmd_ttl(self, conn, args):
        ms = self._ttl_ms(args[1])
        return enc_int(ms if ms < 0 else round(ms / 1000))

    def cmd_pttl(self, conn, args):
        return enc_int(self._ttl_ms(args[1]))

    def _expire_at(self, k, deadline):
        if self.db.lookup(k) is None:
            return enc_int(0)
        if deadline <= now_ms():
            self.db.delete(k)
        else:
            self.db.expires[k] = deadline
        return enc_int(1)

    def cmd_expire(self, conn, args):
        return self._expire_at(args[1], now_ms() + int(args[2]) * 1000)

    def cmd_pexpire(self, conn, args):
        return self._expire_at(args[1], now_ms() + int(args[2]))

    def cmd_expireat(self, conn, args):
        return self._expire_at(args[1], int(args[2]) * 1000)

    def cmd_pexpireat(self, conn, args):
        return self._expire_at(args[1], int(args[2]))

    def cmd_persist(self, conn, args):
        k = args[1]
        if self.db.lookup(k) is None or k not in self.db.expires:
            return enc_int(0)
        del self.db.expires[k]
        return enc_int(1)

    # ---- lists ----

    def cmd_rpush(self, conn, args):
        v = self.db.typed(args[1], list)
        if v is None:
            v = []
        v.extend(args[2:])
        self.db.put(args[1], v)
        return enc_int(len(v))

    def cmd_lpush(self, conn, args):
        v = self.db.typed(args[1], list)
        if v is None:
            v = []
        for x in args[2:]:
            v.insert(0, x)
        self.db.put(args[1], v)
        return enc_int(len(v))

    def _pop(self, k, idx):
        v = self.db.typed(k, list)
        if not v:
            return NIL
        x = v.pop(idx)
        if not v:
            self.db.delete(k)   # Redis removes empty containers
        return enc_bulk(x)

    def cmd_lpop(self, conn, args): return self._pop(args[1], 0)
    def cmd_rpop(self, conn, args): return self._pop(args[1], -1)

    @staticmethod
    def _slice(n, start, stop):
        """Redis-style inclusive range with negative indices."""
        if start < 0:
            start = max(n + start, 0)
        if stop < 0:
            stop = n + stop
        stop = min(stop, n - 1)
        if start > stop or start >= n:
            return []
        return list(range(start, stop + 1))

    def cmd_lrange(self, conn, args):
        v = self.db.typed(args[1], list) or []
        idx = self._slice(len(v), int(args[2]), int(args[3]))
        return enc_array([enc_bulk(v[i]) for i in idx])

    def cmd_llen(self, conn, args):
        return enc_int(len(self.db.typed(args[1], list) or []))

    # ---- hashes ----

    def cmd_hset(self, conn, args):
        if len(args) % 2 != 0:
            err("ERR wrong number of arguments for 'HSET' command")
        v = self.db.typed(args[1], dict)
        if v is None:
            v = {}
        added = 0
        for i in range(2, len(args), 2):
            if args[i] not in v:
                added += 1
            v[args[i]] = args[i + 1]
        self.db.put(args[1], v)
        return enc_int(added)

    def cmd_hget(self, conn, args):
        v = self.db.typed(args[1], dict) or {}
        return enc_bulk(v.get(args[2]))

    def cmd_hgetall(self, conn, args):
        v = self.db.typed(args[1], dict) or {}
        return enc_array([enc_bulk(x) for pair in v.items() for x in pair])

    def cmd_hdel(self, conn, args):
        v = self.db.typed(args[1], dict)
        if v is None:
            return enc_int(0)
        n = sum(v.pop(f, None) is not None for f in args[2:])
        if not v:
            self.db.delete(args[1])
        return enc_int(n)

    def cmd_hlen(self, conn, args):
        return enc_int(len(self.db.typed(args[1], dict) or {}))

    # ---- sets ----

    def cmd_sadd(self, conn, args):
        v = self.db.typed(args[1], set)
        if v is None:
            v = set()
        before = len(v)
        v.update(args[2:])
        self.db.put(args[1], v)
        return enc_int(len(v) - before)

    def cmd_smembers(self, conn, args):
        v = self.db.typed(args[1], set) or set()
        return enc_array([enc_bulk(m) for m in v])

    def cmd_srem(self, conn, args):
        v = self.db.typed(args[1], set)
        if v is None:
            return enc_int(0)
        before = len(v)
        v.difference_update(args[2:])
        if not v:
            self.db.delete(args[1])
        return enc_int(before - len(v))

    def cmd_scard(self, conn, args):
        return enc_int(len(self.db.typed(args[1], set) or set()))

    # ---- sorted sets ----

    def cmd_zadd(self, conn, args):
        if len(args) % 2 != 0:
            err("ERR syntax error")
        v = self.db.typed(args[1], ZSet)
        if v is None:
            v = ZSet()
        added = 0
        for i in range(2, len(args), 2):
            m = args[i + 1]
            if m not in v:
                added += 1
            v[m] = float(args[i])
        self.db.put(args[1], v)
        return enc_int(added)

    def cmd_zscore(self, conn, args):
        v = self.db.typed(args[1], ZSet) or {}
        s = v.get(args[2])
        return enc_bulk(fmt_score(s) if s is not None else None)

    def cmd_zcard(self, conn, args):
        return enc_int(len(self.db.typed(args[1], ZSet) or {}))

    @staticmethod
    def _zorder(v):
        return sorted(v, key=lambda m: (v[m], m))   # score, then lex

    def cmd_zrank(self, conn, args):
        v = self.db.typed(args[1], ZSet)
        if not v or args[2] not in v:
            return NIL
        return enc_int(self._zorder(v).index(args[2]))

    def cmd_zrevrank(self, conn, args):
        v = self.db.typed(args[1], ZSet)
        if not v or args[2] not in v:
            return NIL
        return enc_int(len(v) - 1 - self._zorder(v).index(args[2]))

    def _zrange(self, args, reverse):
        v = self.db.typed(args[1], ZSet) or {}
        order = self._zorder(v)
        if reverse:
            order.reverse()
        withscores = len(args) > 4 and args[4].upper() == b"WITHSCORES"
        idx = self._slice(len(order), int(args[2]), int(args[3]))
        out = []
        for i in idx:
            m = order[i]
            out.append(enc_bulk(m))
            if withscores:
                out.append(enc_bulk(fmt_score(v[m])))
        return enc_array(out)

    def cmd_zrange(self, conn, args):    return self._zrange(args, False)
    def cmd_zrevrange(self, conn, args): return self._zrange(args, True)

    def cmd_zrem(self, conn, args):
        v = self.db.typed(args[1], ZSet)
        if v is None:
            return enc_int(0)
        n = sum(v.pop(m, None) is not None for m in args[2:])
        if not v:
            self.db.delete(args[1])
        return enc_int(n)

    # ---- transactions ----

    def cmd_multi(self, conn, args):
        if conn.multi is not None:
            err("ERR MULTI calls can not be nested")
        conn.multi = []
        return OK

    def cmd_exec(self, conn, args):
        if conn.multi is None:
            err("ERR EXEC without MULTI")
        queued, conn.multi, bad = conn.multi, None, conn.txn_error
        conn.txn_error = False
        if bad:
            return enc_error("EXECABORT Transaction discarded because of previous errors.")
        return enc_array([self.dispatch(conn, q) for q in queued])

    def cmd_discard(self, conn, args):
        if conn.multi is None:
            err("ERR DISCARD without MULTI")
        conn.multi = None
        conn.txn_error = False
        return OK

    # ---- pub/sub ----

    def cmd_subscribe(self, conn, args):
        out = []
        for ch in args[1:]:
            self.channels.setdefault(ch, set()).add(conn)
            conn.channels.add(ch)
            out.append(enc_array([enc_bulk(b"subscribe"), enc_bulk(ch),
                                  enc_int(len(conn.channels))]))
        return b"".join(out)

    def cmd_unsubscribe(self, conn, args):
        targets = args[1:] or list(conn.channels)
        out = []
        for ch in targets:
            conn.channels.discard(ch)
            subs = self.channels.get(ch)
            if subs:
                subs.discard(conn)
                if not subs:
                    del self.channels[ch]
            out.append(enc_array([enc_bulk(b"unsubscribe"), enc_bulk(ch),
                                  enc_int(len(conn.channels))]))
        return b"".join(out) or enc_array([enc_bulk(b"unsubscribe"), NIL, enc_int(0)])

    def cmd_publish(self, conn, args):
        subs = self.channels.get(args[1], set())
        msg = enc_array([enc_bulk(b"message"), enc_bulk(args[1]), enc_bulk(args[2])])
        for c in subs:
            c.outbuf += msg
            self.wants_write(c)
        return enc_int(len(subs))

    # ---- event loop ----

    def wants_write(self, conn):
        if conn.closed:
            return
        events = selectors.EVENT_READ | (selectors.EVENT_WRITE if conn.outbuf else 0)
        self.sel.modify(conn.sock, events, conn)

    def on_accept(self, ls):
        while True:
            try:
                sock, _ = ls.accept()
            except BlockingIOError:
                return
            sock.setblocking(False)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            conn = Conn(sock, authed=not self.requirepass)
            self.sel.register(sock, selectors.EVENT_READ, conn)

    def on_read(self, conn):
        try:
            data = conn.sock.recv(65536)
        except OSError:
            data = b""
        if not data:
            self.drop(conn)
            return
        conn.inbuf += data
        pos = 0
        try:
            while True:
                args, nxt = parse_resp(conn.inbuf, pos)
                if args is None:
                    break
                pos = nxt
                conn.outbuf += self.handle(conn, args)
        except ProtocolError:
            self.drop(conn)
            return
        conn.inbuf = conn.inbuf[pos:]
        self.wants_write(conn)

    def on_write(self, conn):
        try:
            n = conn.sock.send(conn.outbuf)
        except (BlockingIOError, InterruptedError):
            return
        except OSError:
            self.drop(conn)
            return
        conn.outbuf = conn.outbuf[n:]
        self.wants_write(conn)

    def drop(self, conn):
        if conn.closed:
            return
        conn.closed = True
        try:
            self.sel.unregister(conn.sock)
        except (KeyError, ValueError):
            pass
        for ch in list(conn.channels):
            subs = self.channels.get(ch)
            if subs:
                subs.discard(conn)
                if not subs:
                    del self.channels[ch]
        conn.sock.close()

    def serve(self):
        print("miniredis listening on 127.0.0.1:%d" % self.port, flush=True)
        try:
            while True:
                for key, mask in self.sel.select():
                    conn = key.data
                    if conn is None:
                        self.on_accept(key.fileobj)
                        continue
                    if conn.closed:
                        continue
                    if mask & selectors.EVENT_READ:
                        self.on_read(conn)
                    if mask & selectors.EVENT_WRITE and not conn.closed:
                        self.on_write(conn)
        except KeyboardInterrupt:
            pass


def main():
    ap = argparse.ArgumentParser(description="MiniRedis server")
    ap.add_argument("--port", type=int, default=6399)
    ap.add_argument("--aof", metavar="PATH", default=None)
    ap.add_argument("--requirepass", default=None)
    ap.add_argument("--maxkeys", type=int, default=0)
    a = ap.parse_args()
    Server(a.port, a.aof, a.requirepass, a.maxkeys).serve()


if __name__ == "__main__":
    main()
