from dataclasses import dataclass


@dataclass(frozen=True)
class TranscriptionEvent:
    """One transcript update for the in-progress or finished utterance."""

    utterance_id: str
    text: str
    is_final: bool
