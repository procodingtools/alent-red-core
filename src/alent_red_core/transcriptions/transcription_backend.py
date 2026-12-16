from abc import ABC, abstractmethod

from .transcription_stream import TranscriptionStream


class TranscriptionBackend(ABC):
    """Factory opening one streaming session per Transcribe RPC."""

    @abstractmethod
    async def open_stream(
        self, vad_silence_ms: int, language: str | None, model: str
    ) -> TranscriptionStream:
        """Open a transcription stream.

        Args:
            vad_silence_ms: Clamped silence duration ending an utterance.
            language: BCP-47 language code or None for auto-detect.
            model: Transcription model identifier.

        Returns:
            The opened stream.
        """
