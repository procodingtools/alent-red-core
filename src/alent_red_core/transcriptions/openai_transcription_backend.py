from ..common import Logger
from .openai_transcription_stream import OpenAiTranscriptionStream
from .transcription_backend import TranscriptionBackend
from .transcription_stream import TranscriptionStream


class OpenAiTranscriptionBackend(TranscriptionBackend):
    """Realtime-websocket backend: one OpenAI transcription session per stream."""

    def __init__(self, api_key: str, base_url: str | None = None) -> None:
        """Initialize the backend.

        Args:
            api_key: OpenAI API key from the provider row.
            base_url: Optional WS(S) realtime base or HTTP(S) API base override.
        """
        self._logger = Logger.get_logger("transcriptions.openai_backend")
        self._api_key = api_key
        self._base_url = base_url

    async def open_stream(
        self, vad_silence_ms: int, language: str | None, model: str
    ) -> TranscriptionStream:
        """Open one realtime transcription session."""
        realtime_url = OpenAiTranscriptionStream.build_realtime_url(self._base_url)
        stream = OpenAiTranscriptionStream(
            api_key=self._api_key,
            realtime_url=realtime_url,
            vad_silence_ms=vad_silence_ms,
            language=language,
            model=model,
        )
        await stream.open()
        self._logger.debug("stream_opened", model=model)
        return stream
