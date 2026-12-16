from abc import ABC, abstractmethod

from .transcription_event import TranscriptionEvent


class TranscriptionStream(ABC):
    """One live transcription session: audio in, transcript events out."""

    @abstractmethod
    async def push_audio(self, chunk: bytes) -> list[TranscriptionEvent]:
        """Feed one PCM chunk, returning any new transcript events.

        Args:
            chunk: Raw PCM16 mono 16 kHz audio bytes.

        Returns:
            Transcript events produced by this chunk, possibly empty.
        """

    @abstractmethod
    async def flush(self) -> list[TranscriptionEvent]:
        """Force-close the open utterance, returning its final events."""

    @abstractmethod
    async def close(self) -> None:
        """Release the session's resources."""
