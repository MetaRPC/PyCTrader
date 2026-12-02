"""A very small HTTP/2 server that answers one request with bytes of our choice: for failures no gRPC server would send."""
import asyncio
import contextlib
import struct


def frame(kind, flags, stream, body=b""):
    return struct.pack("!I", len(body))[1:] + bytes([kind, flags]) + struct.pack("!I", stream) + body


def headers(*pairs):
    return b"".join(b"\0" + bytes([len(k)]) + k.encode() + bytes([len(v)]) + v.encode() for k, v in pairs)


def grpc_status(status, message):
    """A status that the server really sent."""
    return lambda s: frame(1, 5, s, headers((":status", "200"), ("content-type", "application/grpc"), ("grpc-status", str(status)), ("grpc-message", message)))


def reset(code):
    return lambda s: frame(3, 0, s, struct.pack("!I", code))


def goaway(code, last=0):
    return lambda s: frame(7, 0, 0, struct.pack("!II", last and s, code))


def page(status):
    """The page of a proxy."""
    return lambda s: frame(1, 4, s, headers((":status", str(status)), ("content-type", "text/html"), ("location", "https://elsewhere.example/"))) + frame(0, 1, s, b"<html>")


def no_trailers():
    return lambda s: frame(1, 4, s, headers((":status", "200"), ("content-type", "application/grpc"))) + frame(0, 1, s)


def huge_answer():
    return lambda s: frame(1, 4, s, headers((":status", "200"), ("content-type", "application/grpc"))) + frame(0, 0, s, b"\0" + struct.pack("!I", 20_000_000) + b"x")


class Server:
    """async with Server(answer) as server: server.address, server.requests (how many complete requests arrived)."""

    def __init__(self, answer):
        self.answer, self.requests, self.tasks = answer, 0, []

    async def __aenter__(self):
        self.server = await asyncio.start_server(self.serve, "127.0.0.1", 0)
        self.address = "http://127.0.0.1:%d" % self.server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *_):
        self.server.close()
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)

    async def serve(self, reader, writer):
        self.tasks.append(asyncio.current_task())
        with contextlib.suppress(asyncio.IncompleteReadError, ConnectionError):
            await reader.readexactly(24)
            writer.write(frame(4, 0, 0))
            while True:
                head = await reader.readexactly(9)
                size, kind, flags, stream = int.from_bytes(head[:3], "big"), head[3], head[4], int.from_bytes(head[5:], "big")
                await reader.readexactly(size)
                if kind == 4 and not flags & 1:
                    writer.write(frame(4, 1, 0))
                if kind == 0 and flags & 1:
                    self.requests += 1
                    writer.write(self.answer(stream))
                    await writer.drain()
        writer.close()
