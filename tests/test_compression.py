from __future__ import annotations

import asyncio
import gzip
import tempfile
import unittest
from pathlib import Path

from starlette.applications import Starlette
from starlette.staticfiles import StaticFiles

from app.compression import TextGZipMiddleware

DATA = b"noi dung lap lai " * 1000


class TextGZipTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        for name in ("a.js", "a.mp4", "a.jpg", "a.svg"):
            (Path(self.tmp.name) / name).write_bytes(DATA)
        (Path(self.tmp.name) / "nho.js").write_bytes(b"x")
        self.app = Starlette()
        self.app.mount("/s", StaticFiles(directory=self.tmp.name))
        self.app.add_middleware(TextGZipMiddleware, minimum_size=1000)

    def get(self, path: str, **headers: str) -> tuple[int, dict[str, str], bytes]:
        sent: list[dict] = []

        async def receive() -> dict:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message: dict) -> None:
            sent.append(message)

        raw = [(k.replace("_", "-").encode(), v.encode()) for k, v in headers.items()]
        asyncio.run(self.app({
            "type": "http", "http_version": "1.1", "method": "GET", "path": path, "raw_path": path.encode(),
            "root_path": "", "scheme": "http", "query_string": b"", "headers": raw,
        }, receive, send))
        head = {k.decode().lower(): v.decode() for k, v in sent[0]["headers"]}
        return sent[0]["status"], head, b"".join(m.get("body", b"") for m in sent[1:])

    def test_text_is_compressed(self) -> None:
        for name in ("a.js", "a.svg"):
            _, head, body = self.get(f"/s/{name}", accept_encoding="gzip")
            self.assertEqual(head.get("content-encoding"), "gzip", name)
            self.assertEqual(gzip.decompress(body), DATA)

    def test_media_small_and_no_gzip_are_untouched(self) -> None:
        for name, encoding in (("a.mp4", "gzip"), ("a.jpg", "gzip"), ("a.js", "identity")):
            _, head, body = self.get(f"/s/{name}", accept_encoding=encoding)
            self.assertNotIn("content-encoding", head, name)
            self.assertEqual(head["content-length"], str(len(DATA)))
            self.assertEqual(body, DATA)
        self.assertNotIn("content-encoding", self.get("/s/nho.js", accept_encoding="gzip")[1])

    def test_range_is_untouched(self) -> None:
        for name in ("a.mp4", "a.js"):
            status, head, body = self.get(f"/s/{name}", accept_encoding="gzip", range="bytes=10-1999")
            self.assertEqual(status, 206)
            self.assertNotIn("content-encoding", head)
            self.assertEqual(body, DATA[10:2000])


if __name__ == "__main__":
    unittest.main()
