"""Minimal RESP (REdis Serialization Protocol) client."""
import socket


class ReplyError(Exception):
    """Server returned an error reply (-ERR ...)."""


class MiniRedis:
    def __init__(self, host="127.0.0.1", port=6399, password=None):
        self.sock = socket.create_connection((host, port))
        self.f = self.sock.makefile("rb")
        if password is not None:
            self.execute("AUTH", password)

    def execute(self, *args):
        self.sock.sendall(self._encode(args))
        return self._read()

    def read(self):
        """Read one server push (pub/sub message)."""
        return self._read()

    def close(self):
        try:
            self.f.close()
        finally:
            self.sock.close()

    @staticmethod
    def _encode(args):
        out = [b"*%d\r\n" % len(args)]
        for a in args:
            b = a if isinstance(a, bytes) else str(a).encode()
            out.append(b"$%d\r\n" % len(b) + b + b"\r\n")
        return b"".join(out)

    def _line(self):
        line = self.f.readline()
        if not line:
            raise ConnectionError("server closed the connection")
        return line[:-2]  # strip CRLF

    def _read(self):
        line = self._line()
        kind, rest = line[:1], line[1:]
        if kind == b"+":
            return rest.decode()
        if kind == b"-":
            raise ReplyError(rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b"$":
            n = int(rest)
            if n == -1:
                return None
            return self.f.read(n + 2)[:-2]
        if kind == b"*":
            n = int(rest)
            if n == -1:
                return None
            return [self._read() for _ in range(n)]
        raise ReplyError("protocol error: %r" % line)
