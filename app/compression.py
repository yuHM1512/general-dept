from __future__ import annotations

from starlette.datastructures import Headers
from starlette.middleware.gzip import GZipMiddleware, GZipResponder
from starlette.types import Message, Receive, Scope, Send

_COMPRESSIBLE_TYPES = (
    "text/html", "text/css", "text/plain", "text/csv", "text/javascript",
    "application/javascript", "application/json", "image/svg+xml",
)


class _TextGZipResponder(GZipResponder):
    async def send_with_compression(self, message: Message) -> None:
        if message["type"] == "http.response.start":
            await super().send_with_compression(message)
            content_type = Headers(raw=message["headers"]).get("content-type", "").lower()
            # Partial content must stay untouched: Content-Range refers to the original bytes.
            if message["status"] == 206 or not content_type.startswith(_COMPRESSIBLE_TYPES):
                self.content_type_is_excluded = True
            return
        await super().send_with_compression(message)


class TextGZipMiddleware(GZipMiddleware):
    """Chỉ nén HTML/JSON/CSS/JS/SVG; video, ảnh, Excel và yêu cầu tải từng đoạn (Range) giữ nguyên."""

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and "gzip" in Headers(scope=scope).get("accept-encoding", ""):
            responder = _TextGZipResponder(self.app, self.minimum_size, compresslevel=self.compresslevel)
            await responder(scope, receive, send)
            return
        await self.app(scope, receive, send)
