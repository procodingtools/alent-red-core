import base64
import json
import math
import struct
from collections.abc import AsyncIterator
from typing import cast

import grpc
from grpc.aio import Metadata
from websockets.asyncio.server import ServerConnection, serve

from alent_red_core.generated.proto.agents import messages_pb2 as agents_messages_pb2
from alent_red_core.generated.proto.agents import services_pb2_grpc as agents_grpc
from alent_red_core.generated.proto.conversations import (
    messages_pb2 as conversations_messages_pb2,
)
from alent_red_core.generated.proto.conversations import (
    services_pb2_grpc as conversations_grpc,
)
from alent_red_core.generated.proto.llm_models import (
    messages_pb2 as llm_models_messages_pb2,
)
from alent_red_core.generated.proto.llm_models import (
    services_pb2_grpc as llm_models_grpc,
)
from alent_red_core.generated.proto.messages import (
    messages_pb2 as chat_messages_pb2,
)
from alent_red_core.generated.proto.messages import services_pb2_grpc as chat_grpc
from alent_red_core.generated.proto.preferences import (
    messages_pb2 as preferences_messages_pb2,
)
from alent_red_core.generated.proto.preferences import (
    services_pb2_grpc as preferences_grpc,
)
from alent_red_core.generated.proto.providers import (
    messages_pb2 as providers_messages_pb2,
)
from alent_red_core.generated.proto.providers import services_pb2_grpc as providers_grpc
from alent_red_core.generated.proto.transcriptions import (
    messages_pb2 as transcriptions_messages_pb2,
)
from alent_red_core.generated.proto.transcriptions import (
    services_pb2_grpc as transcriptions_grpc,
)

from .helpers import find_free_port

VOICE_CHUNK = b"\xff\x7f" * 800
SILENCE_CHUNK = b"\x00" * 800
SILENCE_RUN_TO_COMPLETE = 8


def _is_voice(pcm: bytes) -> bool:
    """Decide voice vs silence by RMS energy."""
    sample_count = len(pcm) // 2
    if sample_count == 0:
        return False
    total = 0
    for (sample,) in struct.iter_unpack("<h", pcm[: sample_count * 2]):
        total += sample * sample
    return math.sqrt(total / sample_count) >= 500.0


async def _fake_realtime(connection: ServerConnection, seen_update: dict[str, object]) -> None:
    """Speak the realtime transcription protocol over a local socket.

    Emits a delta per voice append and auto-completes after a silence run,
    mimicking server VAD without any network or key.
    """
    append_count = 0
    voice_seen = False
    pending = False
    silence_run = 0
    async for message in connection:
        if isinstance(message, bytes):
            continue
        event = json.loads(message)
        event_type = event.get("type", "")
        if event_type == "session.update":
            session = event.get("session", {})
            if isinstance(session, dict):
                seen_update.update(session)
            await connection.send(
                json.dumps({"type": "session.updated", "session": {"type": "transcription"}})
            )
        elif event_type == "input_audio_buffer.append":
            raw_audio = event.get("audio", "")
            pcm = base64.b64decode(raw_audio) if isinstance(raw_audio, str) else b""
            if _is_voice(pcm):
                append_count += 1
                voice_seen = True
                pending = True
                silence_run = 0
                await connection.send(
                    json.dumps(
                        {
                            "type": "conversation.item.input_audio_transcription.delta",
                            "event_id": f"evt_{append_count}",
                            "item_id": "item_ws_1",
                            "content_index": 0,
                            "delta": f"hello {append_count}",
                        }
                    )
                )
            elif voice_seen:
                silence_run += 1
                if pending and silence_run >= SILENCE_RUN_TO_COMPLETE:
                    pending = False
                    voice_seen = False
                    silence_run = 0
                    await connection.send(
                        json.dumps(
                            {
                                "type": "conversation.item.input_audio_transcription.completed",
                                "event_id": "evt_silence_done",
                                "item_id": "item_ws_1",
                                "content_index": 0,
                                "transcript": "hello world",
                                "usage": {"type": "duration", "seconds": 0.5},
                            }
                        )
                    )
        elif event_type == "input_audio_buffer.commit":
            if pending:
                pending = False
                voice_seen = False
                silence_run = 0
                await connection.send(
                    json.dumps(
                        {
                            "type": "conversation.item.input_audio_transcription.completed",
                            "event_id": "evt_done",
                            "item_id": "item_ws_1",
                            "content_index": 0,
                            "transcript": "hello world",
                            "usage": {"type": "duration", "seconds": 0.5},
                        }
                    )
                )
            else:
                await connection.send(json.dumps({"type": "input_audio_buffer.committed"}))


async def _request_stream(
    requests: list[transcriptions_messages_pb2.TranscribeRequest],
) -> AsyncIterator[transcriptions_messages_pb2.TranscribeRequest]:
    """Replay a fixed list of requests as an async stream."""
    for request in requests:
        yield request


def _error_code(error: grpc.aio.AioRpcError) -> str | None:
    """Read the error-code trailing metadata entry."""
    metadata = cast(Metadata, error.trailing_metadata())
    value = metadata.get("error-code")
    if isinstance(value, bytes):
        return value.decode()
    return value


class TranscriptionStreamHarness:
    """Local fake realtime server plus provider wired to the default model."""

    def __init__(self, channel: grpc.aio.Channel) -> None:
        """Initialize the harness (call open before use)."""
        self._channel = channel
        self.seen_update: dict[str, object] = {}
        self.provider_id = ""

    async def open(self) -> None:
        """Start the fake server and point the OpenAI base URL at it."""
        seen_update = self.seen_update

        async def _handler(connection: ServerConnection) -> None:
            await _fake_realtime(connection, seen_update)

        port = find_free_port()
        self._server = serve(_handler, "127.0.0.1", port)
        await self._server.__aenter__()

        preferences_stub = preferences_grpc.PreferencesStub(self._channel)  # type: ignore[no-untyped-call]
        await preferences_stub.SaveMany(
            preferences_messages_pb2.SaveManyPreferencesRequest(
                preferences=[
                    preferences_messages_pb2.PreferenceInput(
                        key=preferences_messages_pb2.PREFERENCE_KEY_OPEN_AI_BASE_URL,
                        value=preferences_messages_pb2.PreferenceValue(
                            string_value=preferences_messages_pb2.PreferenceValueString(
                                value=f"ws://127.0.0.1:{port}"
                            )
                        ),
                    )
                ]
            )
        )

        providers_stub = providers_grpc.ProvidersStub(self._channel)  # type: ignore[no-untyped-call]
        provider_response = await providers_stub.Save(
            providers_messages_pb2.SaveProviderRequest(
                provider=providers_messages_pb2.ProviderInput(
                    name="transcription-ws-provider",
                    config=providers_messages_pb2.ProviderConfig(
                        openai=providers_messages_pb2.ProviderConfigOpenAI(api_key="test-key")
                    ),
                )
            )
        )
        self.provider_id = provider_response.provider.id

    async def close(self) -> None:
        """Stop the fake server."""
        await self._server.__aexit__(None, None, None)

    def config(self, sample_rate_hz: int = 16000) -> transcriptions_messages_pb2.TranscribeConfig:
        """Build a config using the default model and the wired provider."""
        return transcriptions_messages_pb2.TranscribeConfig(
            sample_rate_hz=sample_rate_hz, provider_id=self.provider_id
        )


class TestTranscriptionsService:
    """E2E tests for the Transcriptions bidi streaming service."""

    async def test_open_sends_live_session_update(self, channel: grpc.aio.Channel) -> None:
        """The realtime session selects gpt-live-transcribe with null turn detection."""
        harness = TranscriptionStreamHarness(channel)
        await harness.open()
        try:
            stub = transcriptions_grpc.TranscriptionsStub(channel)  # type: ignore[no-untyped-call]
            requests = [
                transcriptions_messages_pb2.TranscribeRequest(config=harness.config()),
                transcriptions_messages_pb2.TranscribeRequest(audio_chunk=VOICE_CHUNK),
                transcriptions_messages_pb2.TranscribeRequest(
                    flush=transcriptions_messages_pb2.TranscribeFlush()
                ),
            ]
            responses = [response async for response in stub.Transcribe(_request_stream(requests))]
        finally:
            await harness.close()

        session = harness.seen_update
        audio = cast(dict[str, object], session.get("audio", {}))
        audio_in = cast(dict[str, object], audio.get("input", {}))
        transcription = cast(dict[str, object], audio_in.get("transcription", {}))
        assert session.get("type") == "transcription"
        assert transcription.get("model") == "gpt-live-transcribe"
        assert audio_in.get("turn_detection") is None
        assert "language" not in transcription
        finals = [response for response in responses if response.is_final]
        assert len(finals) == 1
        assert finals[0].text == "hello world"

    async def test_partials_share_utterance_id_and_single_final(
        self, channel: grpc.aio.Channel
    ) -> None:
        """Server partials share one utterance id, then exactly one final arrives."""
        harness = TranscriptionStreamHarness(channel)
        await harness.open()
        try:
            stub = transcriptions_grpc.TranscriptionsStub(channel)  # type: ignore[no-untyped-call]
            requests = [
                transcriptions_messages_pb2.TranscribeRequest(config=harness.config()),
                transcriptions_messages_pb2.TranscribeRequest(audio_chunk=VOICE_CHUNK),
                transcriptions_messages_pb2.TranscribeRequest(audio_chunk=VOICE_CHUNK),
                transcriptions_messages_pb2.TranscribeRequest(audio_chunk=VOICE_CHUNK),
                transcriptions_messages_pb2.TranscribeRequest(
                    flush=transcriptions_messages_pb2.TranscribeFlush()
                ),
            ]
            responses = [response async for response in stub.Transcribe(_request_stream(requests))]
        finally:
            await harness.close()

        assert len(responses) >= 2
        utterance_ids = {response.utterance_id for response in responses}
        assert utterance_ids == {"item_ws_1"}
        finals = [response for response in responses if response.is_final]
        assert len(finals) == 1
        assert finals[0].text.strip() != ""
        partials = [response for response in responses if not response.is_final]
        assert len(partials) >= 1
        assert responses[-1].is_final is True

    async def test_silence_completion_without_flush(self, channel: grpc.aio.Channel) -> None:
        """A server-side silence completion surfaces as a final with no flush."""
        harness = TranscriptionStreamHarness(channel)
        await harness.open()
        try:
            stub = transcriptions_grpc.TranscriptionsStub(channel)  # type: ignore[no-untyped-call]
            requests = [
                transcriptions_messages_pb2.TranscribeRequest(config=harness.config()),
                transcriptions_messages_pb2.TranscribeRequest(audio_chunk=VOICE_CHUNK),
                transcriptions_messages_pb2.TranscribeRequest(audio_chunk=VOICE_CHUNK),
            ] + [
                transcriptions_messages_pb2.TranscribeRequest(audio_chunk=SILENCE_CHUNK)
                for _ in range(16)
            ]
            responses = [response async for response in stub.Transcribe(_request_stream(requests))]
        finally:
            await harness.close()

        finals = [response for response in responses if response.is_final]
        assert len(finals) == 1
        assert finals[0].text.strip() != ""

    async def test_bad_sample_rate_is_invalid_argument(self, channel: grpc.aio.Channel) -> None:
        """A non-16kHz config must fail with INVALID_ARGUMENT."""
        stub = transcriptions_grpc.TranscriptionsStub(channel)  # type: ignore[no-untyped-call]
        config = transcriptions_messages_pb2.TranscribeConfig(sample_rate_hz=8000)
        try:
            async for _ in stub.Transcribe(
                _request_stream([transcriptions_messages_pb2.TranscribeRequest(config=config)])
            ):
                pass
            raise AssertionError("Expected INVALID_ARGUMENT for bad sample rate")
        except grpc.aio.AioRpcError as error:
            assert _error_code(error) == "INVALID_ARGUMENT"

    async def test_audio_before_config_is_invalid_argument(self, channel: grpc.aio.Channel) -> None:
        """The first stream message must be config, not audio."""
        stub = transcriptions_grpc.TranscriptionsStub(channel)  # type: ignore[no-untyped-call]
        requests = [
            transcriptions_messages_pb2.TranscribeRequest(audio_chunk=VOICE_CHUNK),
        ]
        try:
            async for _ in stub.Transcribe(_request_stream(requests)):
                pass
            raise AssertionError("Expected INVALID_ARGUMENT for audio-first stream")
        except grpc.aio.AioRpcError as error:
            assert _error_code(error) == "INVALID_ARGUMENT"

    async def test_pause_then_save_ordering_after_final(self, channel: grpc.aio.Channel) -> None:
        """Overlay sequence Pause (idle no-op) then Save persists the utterance."""
        providers_stub = providers_grpc.ProvidersStub(channel)  # type: ignore[no-untyped-call]
        provider_response = await providers_stub.Save(
            providers_messages_pb2.SaveProviderRequest(
                provider=providers_messages_pb2.ProviderInput(
                    name="transcription-test-provider",
                    config=providers_messages_pb2.ProviderConfig(
                        openai=providers_messages_pb2.ProviderConfigOpenAI(api_key="test-key")
                    ),
                )
            )
        )

        llm_models_stub = llm_models_grpc.LlmModelsStub(channel)  # type: ignore[no-untyped-call]
        llm_model_response = await llm_models_stub.Save(
            llm_models_messages_pb2.SaveLlmModelRequest(
                llm_model=llm_models_messages_pb2.LlmModelInput(
                    name="transcription-test-model",
                    model_id="gpt-4o-mini",
                    context_window_tokens_count=8000,
                    max_output_tokens_count=512,
                    top_p=1.0,
                    provider_id=provider_response.provider.id,
                )
            )
        )

        agents_stub = agents_grpc.AgentsStub(channel)  # type: ignore[no-untyped-call]
        agent_response = await agents_stub.Save(
            agents_messages_pb2.SaveAgentRequest(
                agent=agents_messages_pb2.AgentInput(
                    name="transcription-test-agent",
                    llm_model_id=llm_model_response.llm_model.id,
                )
            )
        )

        conversations_stub = conversations_grpc.ConversationsStub(channel)  # type: ignore[no-untyped-call]
        conversation_response = await conversations_stub.Save(
            conversations_messages_pb2.SaveConversationRequest(
                conversation=conversations_messages_pb2.ConversationInput(
                    agent_id=agent_response.agent.id
                )
            )
        )
        conversation_id = conversation_response.conversation.id

        await conversations_stub.Pause(
            conversations_messages_pb2.PauseConversationRequest(id=conversation_id)
        )

        messages_stub = chat_grpc.MessagesStub(channel)  # type: ignore[no-untyped-call]
        save_response = await messages_stub.Save(
            chat_messages_pb2.SaveMessageRequest(
                message_content_user_input=chat_messages_pb2.MessageContentUserInput(
                    text="hello world",
                    conversation_id=conversation_id,
                )
            )
        )

        assert save_response.message.content.user.text == "hello world"
