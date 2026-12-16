import asyncio
import base64
import json
import struct
import urllib.parse

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from ..common import Logger
from ..models import Error, ErrorCode
from .transcription_event import TranscriptionEvent
from .transcription_stream import TranscriptionStream


class OpenAiTranscriptionStream(TranscriptionStream):
    """One OpenAI realtime transcription session over websocket.

    Protocol (developers.openai.com realtime-transcription guide): connect to
    ``{base}/realtime?intent=transcription`` with bearer auth (no model in the
    URL), then send ``session.update`` with ``type: transcription`` selecting
    ``gpt-live-transcribe``. The model manages its own segmentation, so
    ``turn_detection`` is null and language hints go in the ``languages``
    array. Audio streams via ``input_audio_buffer.append``; the server emits
    ``conversation.item.input_audio_transcription.delta`` partials and one
    ``.completed`` final per segment, both keyed by ``item_id`` which becomes
    the gRPC ``utterance_id``.
    """

    session_updated_timeout_seconds = 10.0
    drain_timeout_seconds = 0.05
    flush_timeout_seconds = 15.0

    def __init__(
        self,
        api_key: str,
        realtime_url: str,
        vad_silence_ms: int,
        language: str | None,
        model: str,
    ) -> None:
        """Initialize the stream (connects on open).

        Args:
            api_key: OpenAI API key from the provider row.
            realtime_url: Full wss realtime URL including model and intent.
            vad_silence_ms: Clamped silence duration ending an utterance.
            language: BCP-47 language code or None for auto-detect.
            model: Transcription model identifier.
        """
        self._logger = Logger.get_logger("transcriptions.openai_stream")
        self._api_key = api_key
        self._realtime_url = realtime_url
        self._vad_silence_ms = vad_silence_ms
        self._language = language
        self._model = model
        self._connection: ClientConnection | None = None
        self._partials: dict[str, str] = {}
        self._appended_since_commit = False

    async def open(self) -> None:
        """Connect and configure the transcription session."""
        self._logger.debug("open_started", model=self._model)
        try:
            self._connection = await connect(
                self._realtime_url,
                additional_headers={
                    "Authorization": f"Bearer {self._api_key}",
                },
            )
        except InvalidStatus as exception:
            raise self._map_handshake_error(exception) from exception
        except (TimeoutError, asyncio.TimeoutError) as exception:
            raise Error(ErrorCode.TIMEOUT, "Transcription connection timed out") from exception
        except OSError as exception:
            raise Error(ErrorCode.INTERNAL, "Transcription connection failed") from exception
        await self._send_session_update()
        await self._await_session_updated()
        self._logger.debug("open_completed", model=self._model)

    async def push_audio(self, chunk: bytes) -> list[TranscriptionEvent]:
        """Append one chunk and return any transcript events it produced."""
        connection = self._require_connection()
        upsampled = self._resample_16k_to_24k(chunk)
        await connection.send(
            json.dumps(
                {
                    "type": "input_audio_buffer.append",
                    "audio": base64.b64encode(upsampled).decode("ascii"),
                }
            )
        )
        self._appended_since_commit = True
        return await self._drain(OpenAiTranscriptionStream.drain_timeout_seconds)

    async def flush(self) -> list[TranscriptionEvent]:
        """Commit the buffer and wait for its final transcript."""
        connection = self._require_connection()
        if not self._appended_since_commit:
            return []
        self._appended_since_commit = False
        await connection.send(json.dumps({"type": "input_audio_buffer.commit"}))
        return await self._drain(OpenAiTranscriptionStream.flush_timeout_seconds)

    async def close(self) -> None:
        """Close the websocket session."""
        connection = self._connection
        self._connection = None
        if connection is not None:
            try:
                await connection.close()
            except (ConnectionClosed, OSError):
                pass
            self._logger.debug("close_completed")

    async def _send_session_update(self) -> None:
        """Configure the server session with our language hints.

        gpt-live-transcribe manages its own segmentation (turn_detection
        must be null) and takes a languages array instead of language.
        """
        connection = self._require_connection()
        transcription: dict[str, object] = {"model": self._model}
        if self._language is not None:
            transcription["languages"] = [self._language.split("-")[0].lower()]
        await connection.send(
            json.dumps(
                {
                    "type": "session.update",
                    "session": {
                        "type": "transcription",
                        "audio": {
                            "input": {
                                "format": {"type": "audio/pcm", "rate": 24000},
                                "transcription": transcription,
                                "turn_detection": None,
                            }
                        },
                    },
                }
            )
        )

    async def _await_session_updated(self) -> None:
        """Wait for the server's session confirmation."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + OpenAiTranscriptionStream.session_updated_timeout_seconds
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise Error(ErrorCode.TIMEOUT, "Transcription session timed out")
            try:
                event = await asyncio.wait_for(self._recv_json(), timeout=remaining)
            except (asyncio.TimeoutError, TimeoutError) as exception:
                raise Error(ErrorCode.TIMEOUT, "Transcription session timed out") from exception
            event_type = event.get("type", "")
            if event_type == "session.updated":
                return
            if event_type == "error":
                raise self._map_server_error(event)

    async def _drain(self, timeout_seconds: float) -> list[TranscriptionEvent]:
        """Collect transcript events for up to timeout_seconds."""
        events: list[TranscriptionEvent] = []
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_seconds
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return events
            try:
                event = await asyncio.wait_for(self._recv_json(), timeout=remaining)
            except (asyncio.TimeoutError, TimeoutError):
                return events
            parsed = self._parse_event(event)
            if parsed is not None:
                events.append(parsed)
                if parsed.is_final:
                    return events

    def _parse_event(self, event: dict[str, object]) -> TranscriptionEvent | None:
        """Convert one server event to a transcript event or None."""
        event_type = event.get("type", "")
        if event_type == "conversation.item.input_audio_transcription.delta":
            item_id = event.get("item_id")
            delta = event.get("delta")
            if not isinstance(item_id, str) or not isinstance(delta, str):
                return None
            cumulative = self._partials.get(item_id, "") + delta
            self._partials[item_id] = cumulative
            return TranscriptionEvent(utterance_id=item_id, text=cumulative, is_final=False)
        if event_type == "conversation.item.input_audio_transcription.completed":
            item_id = event.get("item_id")
            transcript = event.get("transcript")
            if not isinstance(item_id, str) or not isinstance(transcript, str):
                return None
            self._partials.pop(item_id, None)
            if not transcript.strip():
                self._logger.debug("utterance_blank", utterance_id=item_id)
                return None
            self._logger.debug(
                "utterance_finalized", utterance_id=item_id, text_length=len(transcript)
            )
            return TranscriptionEvent(utterance_id=item_id, text=transcript, is_final=True)
        if event_type == "conversation.item.input_audio_transcription.failed":
            raise Error(ErrorCode.INVALID_RESPONSE, "Transcription failed")
        if event_type == "error":
            raise self._map_server_error(event)
        return None

    async def _recv_json(self) -> dict[str, object]:
        """Receive one JSON server event."""
        connection = self._require_connection()
        try:
            message = await connection.recv()
        except ConnectionClosed as exception:
            raise Error(ErrorCode.INTERNAL, "Transcription connection closed") from exception
        if isinstance(message, bytes):
            raise Error(ErrorCode.INVALID_RESPONSE, "Transcription response malformed")
        parsed = json.loads(message)
        if not isinstance(parsed, dict):
            raise Error(ErrorCode.INVALID_RESPONSE, "Transcription response malformed")
        return parsed

    def _require_connection(self) -> ClientConnection:
        """Return the live connection or raise when not opened."""
        if self._connection is None:
            raise Error(ErrorCode.INTERNAL, "Transcription stream not opened")
        return self._connection

    def _map_server_error(self, event: dict[str, object]) -> Error:
        """Map a server error event to an Error."""
        raw_error = event.get("error")
        code = raw_error.get("code", "") if isinstance(raw_error, dict) else ""
        message = raw_error.get("message", "") if isinstance(raw_error, dict) else ""
        self._logger.debug("server_error", code=str(code))
        code_text = code if isinstance(code, str) else ""
        if "rate_limit" in code_text or "rate_limit" in str(message):
            return Error(ErrorCode.RATE_LIMIT, "Transcription rate limited")
        if "invalid_api_key" in code_text or "authentication" in code_text:
            return Error(ErrorCode.INVALID_ARGUMENT, "Transcription request rejected")
        return Error(ErrorCode.INVALID_RESPONSE, "Transcription failed")

    def _map_handshake_error(self, exception: InvalidStatus) -> Error:
        """Map a websocket handshake failure to an Error."""
        status_code = exception.response.status_code
        if status_code == 401 or status_code == 403:
            return Error(ErrorCode.INVALID_ARGUMENT, "Transcription request rejected")
        if status_code == 429:
            return Error(ErrorCode.RATE_LIMIT, "Transcription rate limited")
        return Error(ErrorCode.INVALID_RESPONSE, "Transcription connection rejected")

    def _resample_16k_to_24k(self, chunk: bytes) -> bytes:
        """Upsample PCM16 mono 16 kHz to 24 kHz by linear interpolation."""
        sample_count = len(chunk) // 2
        if sample_count == 0:
            return b""
        samples = struct.unpack(f"<{sample_count}h", chunk[: sample_count * 2])
        output_count = sample_count * 3 // 2
        output = [0] * output_count
        for index in range(output_count):
            position = index * 2 / 3
            left = int(position)
            fraction = position - left
            right = left + 1 if left + 1 < sample_count else left
            output[index] = int(samples[left] + (samples[right] - samples[left]) * fraction)
        return struct.pack(f"<{output_count}h", *output)

    @staticmethod
    def build_realtime_url(base_url: str | None) -> str:
        """Build the realtime websocket URL from a WS(S) or HTTP(S) base URL."""
        query = urllib.parse.urlencode({"intent": "transcription"})
        if base_url is None:
            return f"wss://api.openai.com/v1/realtime?{query}"
        parsed = urllib.parse.urlsplit(base_url)
        scheme = parsed.scheme.lower()
        if scheme == "ws" or scheme == "wss":
            base = base_url.rstrip("/")
        elif scheme == "http":
            base = "ws://" + parsed.netloc + parsed.path.rstrip("/")
        elif scheme == "https":
            base = "wss://" + parsed.netloc + parsed.path.rstrip("/")
        else:
            raise Error(ErrorCode.INVALID_ARGUMENT, "Unsupported transcription base URL")
        return f"{base}/realtime?{query}"
