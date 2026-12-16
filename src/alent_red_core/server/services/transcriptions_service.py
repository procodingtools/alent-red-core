import asyncio
import re
import struct
from typing import AsyncIterator
from uuid import UUID

import certifi
import grpc
import httpx

from ...common import Logger
from ...database import Database
from ...generated.proto.transcriptions import messages_pb2, services_pb2_grpc
from ...models import (
    Error,
    ErrorCode,
    PreferenceKey,
    PreferenceValueType,
    ProviderConfigType,
)
from ...transcriptions import (
    OpenAiTranscriptionBackend,
    TranscriptionBackend,
    TranscriptionEvent,
    TranscriptionStream,
)
from ..utils import map_exception_to_error


class TranscriptionsService(services_pb2_grpc.TranscriptionsServicer):
    """Live transcription service (bidi audio in, transcript events out)."""

    required_sample_rate_hz = 16000
    min_chunk_bytes = 640
    max_chunk_bytes = 3200
    default_model = "gpt-live-transcribe"
    default_vad_silence_ms = 700
    min_vad_silence_ms = 200
    max_vad_silence_ms = 2000
    synthesize_chunk_bytes = 3200
    synthesize_max_text_length = 4096
    synthesize_timeout_seconds = 60.0
    openai_tts_model = "tts-1"
    openai_default_voice = "alloy"
    openai_voice_alias = "openai-tts"
    elevenlabs_voice_alias = "elevenlabs-tts"
    elevenlabs_default_voice_id = "21m00Tcm4TlvDq8ikWAM"
    elevenlabs_default_model = "eleven_multilingual_v2"
    language_pattern = re.compile(r"^[A-Za-z]{2,8}(-[A-Za-z0-9]{1,8})*$")

    def __init__(self, database: Database) -> None:
        """Initialize the transcriptions service.

        Args:
            database: Database instance for provider and preference access.
        """
        self._database = database
        self._logger = Logger.get_logger("server.services.transcriptions")

    async def Transcribe(
        self,
        request_iterator: AsyncIterator[messages_pb2.TranscribeRequest],
        context: grpc.aio.ServicerContext[
            messages_pb2.TranscribeRequest, messages_pb2.TranscribeResponse
        ],
    ) -> AsyncIterator[messages_pb2.TranscribeResponse]:
        """Stream audio chunks in, stream transcript events out."""
        try:
            self._logger.debug("transcribe_called")
            backend: TranscriptionBackend | None = None
            stream: TranscriptionStream | None = None
            language: str | None = None
            chunks_received = 0
            bytes_received = 0
            partials_sent = 0
            finals_sent = 0
            flush_count = 0
            async for request in request_iterator:
                which = request.WhichOneof("request")
                if stream is None:
                    if which != "config":
                        raise Error(
                            ErrorCode.INVALID_ARGUMENT,
                            "First message must be config",
                        )
                    backend, language, model, vad_silence_ms, conversation_id = (
                        await self._build_stream(request.config)
                    )
                    stream = await backend.open_stream(vad_silence_ms, language, model)
                    if conversation_id is not None:
                        self._logger.debug(
                            "transcribe_configured",
                            model=model,
                            conversation_id=conversation_id,
                        )
                    else:
                        self._logger.debug("transcribe_configured", model=model)
                    continue
                if which == "config":
                    raise Error(ErrorCode.INVALID_ARGUMENT, "Config already sent")
                if which == "audio_chunk":
                    self._validate_chunk(request.audio_chunk)
                    if chunks_received == 0:
                        self._logger.debug(
                            "first_audio_received", byte_count=len(request.audio_chunk)
                        )
                    chunks_received += 1
                    bytes_received += len(request.audio_chunk)
                    for event in await stream.push_audio(request.audio_chunk):
                        if event.is_final:
                            finals_sent += 1
                        else:
                            partials_sent += 1
                        yield self._build_response(event, language)
                elif which == "flush":
                    flush_count += 1
                    for event in await stream.flush():
                        if event.is_final:
                            finals_sent += 1
                        else:
                            partials_sent += 1
                        yield self._build_response(event, language)
                else:
                    raise Error(ErrorCode.INVALID_ARGUMENT, "Empty transcribe request")
            if stream is not None:
                for event in await stream.flush():
                    if event.is_final:
                        finals_sent += 1
                    else:
                        partials_sent += 1
                    yield self._build_response(event, language)
                await stream.close()
            self._logger.debug(
                "transcribe_completed",
                chunks=chunks_received,
                bytes=bytes_received,
                partials=partials_sent,
                finals=finals_sent,
                flushes=flush_count,
            )
        except asyncio.CancelledError:
            self._logger.debug(
                "transcribe_cancelled",
                chunks=chunks_received,
                bytes=bytes_received,
                partials=partials_sent,
                finals=finals_sent,
                flushes=flush_count,
            )
            if stream is not None:
                try:
                    await stream.close()
                except Exception as close_exception:
                    self._logger.debug("close_failed_on_cancel", error=str(close_exception))
            raise
        except Exception as exception:
            status_code, error_code, error_message = map_exception_to_error(exception)
            trailing_metadata: tuple[tuple[str, str], ...] = (("error-code", error_code.value),)
            if error_message is not None:
                trailing_metadata = trailing_metadata + (("error-message", error_message),)
            await context.abort(
                code=status_code,
                details="Operation failed",
                trailing_metadata=trailing_metadata,
            )
            # Unreachable, keeps the async-generator type checker satisfied.
            return
            yield  # pragma: no cover

    async def Synthesize(
        self,
        request: messages_pb2.SynthesizeRequest,
        context: grpc.aio.ServicerContext[
            messages_pb2.SynthesizeRequest, messages_pb2.SynthesizeResponse
        ],
    ) -> AsyncIterator[messages_pb2.SynthesizeResponse]:
        """Synthesize text to PCM16 mono 16 kHz audio, streamed in chunks."""
        try:
            self._logger.debug("synthesize_called")
            pcm = await self._synthesize(request)
            for index in range(0, len(pcm), TranscriptionsService.synthesize_chunk_bytes):
                chunk = pcm[index : index + TranscriptionsService.synthesize_chunk_bytes]
                is_final = index + TranscriptionsService.synthesize_chunk_bytes >= len(pcm)
                yield messages_pb2.SynthesizeResponse(audio_chunk=chunk, is_final=is_final)
            self._logger.debug("synthesize_completed", byte_count=len(pcm))
        except asyncio.CancelledError:
            self._logger.debug("synthesize_cancelled")
            raise
        except Exception as exception:
            status_code, error_code, error_message = map_exception_to_error(exception)
            trailing_metadata: tuple[tuple[str, str], ...] = (("error-code", error_code.value),)
            if error_message is not None:
                trailing_metadata = trailing_metadata + (("error-message", error_message),)
            await context.abort(
                code=status_code,
                details="Operation failed",
                trailing_metadata=trailing_metadata,
            )
            # Unreachable, keeps the async-generator type checker satisfied.
            return
            yield  # pragma: no cover

    async def _synthesize(self, request: messages_pb2.SynthesizeRequest) -> bytes:
        """Validate the request and return the full PCM16 mono 16 kHz audio."""
        if not request.HasField("provider_id"):
            raise Error(ErrorCode.INVALID_ARGUMENT, "provider_id is required")
        try:
            provider_id = UUID(request.provider_id)
        except ValueError as exception:
            raise Error(ErrorCode.INVALID_ARGUMENT, "Invalid provider id") from exception
        provider = await self._database.providers.get(provider_id)
        if provider is None:
            raise Error(ErrorCode.NOT_FOUND, "Provider not found")
        voice = request.voice.strip()
        if not voice:
            raise Error(ErrorCode.INVALID_ARGUMENT, "Voice is required")
        text = request.text.strip()
        if not text:
            raise Error(ErrorCode.INVALID_ARGUMENT, "Text is required")
        if len(text) > TranscriptionsService.synthesize_max_text_length:
            raise Error(ErrorCode.INVALID_ARGUMENT, "Text too long")
        if request.HasField("sample_rate_hz"):
            if request.sample_rate_hz != TranscriptionsService.required_sample_rate_hz:
                raise Error(ErrorCode.INVALID_ARGUMENT, "Only 16000 Hz sample rate supported")
        language: str | None = None
        if request.HasField("language_code"):
            if not TranscriptionsService.language_pattern.match(request.language_code):
                raise Error(ErrorCode.INVALID_ARGUMENT, "Invalid language code")
            language = request.language_code
        if provider.config.type == ProviderConfigType.OPENAI:
            base_url = await self._load_openai_base_url()
            voice_id = voice
            if voice == TranscriptionsService.openai_voice_alias:
                voice_id = TranscriptionsService.openai_default_voice
            return await self._synthesize_openai(
                api_key=provider.config.api_key,
                base_url=base_url,
                voice=voice_id,
                text=text,
            )
        if provider.config.type == ProviderConfigType.CUSTOM:
            if provider.config.api_key is None:
                raise Error(ErrorCode.INVALID_ARGUMENT, "Custom provider needs an api key")
            base_url = str(provider.config.base_url)
            if TranscriptionsService._is_elevenlabs_url(base_url):
                voice_id = voice
                if voice == TranscriptionsService.elevenlabs_voice_alias:
                    voice_id = TranscriptionsService.elevenlabs_default_voice_id
                return await self._synthesize_elevenlabs(
                    api_key=provider.config.api_key,
                    base_url=base_url,
                    voice_id=voice_id,
                    text=text,
                    language=language,
                )
            voice_id = voice
            if voice == TranscriptionsService.openai_voice_alias:
                voice_id = TranscriptionsService.openai_default_voice
            return await self._synthesize_openai(
                api_key=provider.config.api_key,
                base_url=base_url,
                voice=voice_id,
                text=text,
            )
        raise Error(
            ErrorCode.NOT_SUPPORTED,
            f"Synthesis not supported for provider type: {provider.config.type}",
        )

    async def _synthesize_openai(
        self, api_key: str, base_url: str | None, voice: str, text: str
    ) -> bytes:
        """Call an OpenAI-compatible audio/speech endpoint and return 16 kHz PCM."""
        base = (base_url or "https://api.openai.com/v1").rstrip("/")
        url = f"{base}/audio/speech"
        payload: dict[str, object] = {
            "model": TranscriptionsService.openai_tts_model,
            "input": text,
            "voice": voice,
            "response_format": "pcm",
        }
        try:
            async with httpx.AsyncClient(
                verify=certifi.where(),
                timeout=TranscriptionsService.synthesize_timeout_seconds,
            ) as client:
                response = await client.post(
                    url,
                    headers={"Authorization": f"Bearer {api_key}"},
                    json=payload,
                )
        except httpx.TimeoutException as exception:
            raise Error(ErrorCode.TIMEOUT, "Synthesis timed out") from exception
        except httpx.HTTPError as exception:
            raise Error(ErrorCode.INTERNAL, "Synthesis connection failed") from exception
        if response.status_code == 401 or response.status_code == 403:
            raise Error(ErrorCode.INVALID_ARGUMENT, "Synthesis request rejected")
        if response.status_code == 429:
            raise Error(ErrorCode.RATE_LIMIT, "Synthesis rate limited")
        if response.status_code == 400:
            raise Error(ErrorCode.INVALID_ARGUMENT, "Synthesis request rejected")
        if response.status_code != 200:
            raise Error(ErrorCode.INVALID_RESPONSE, "Synthesis failed")
        raw = response.content
        if not raw or len(raw) % 2 != 0:
            raise Error(ErrorCode.INVALID_RESPONSE, "Synthesis response malformed")
        return TranscriptionsService._resample_24k_to_16k(raw)

    async def _synthesize_elevenlabs(
        self, api_key: str, base_url: str, voice_id: str, text: str, language: str | None
    ) -> bytes:
        """Call the ElevenLabs text-to-speech endpoint and return 16 kHz PCM."""
        base = base_url.rstrip("/")
        if base.lower().endswith("/v1"):
            url = f"{base}/text-to-speech/{voice_id}?output_format=pcm_16000"
        else:
            url = f"{base}/v1/text-to-speech/{voice_id}?output_format=pcm_16000"
        payload: dict[str, object] = {
            "text": text,
            "model_id": TranscriptionsService.elevenlabs_default_model,
        }
        if language is not None:
            payload["language_code"] = language.split("-")[0].lower()
        try:
            async with httpx.AsyncClient(
                verify=certifi.where(),
                timeout=TranscriptionsService.synthesize_timeout_seconds,
            ) as client:
                response = await client.post(
                    url,
                    headers={"xi-api-key": api_key, "Content-Type": "application/json"},
                    json=payload,
                )
        except httpx.TimeoutException as exception:
            raise Error(ErrorCode.TIMEOUT, "Synthesis timed out") from exception
        except httpx.HTTPError as exception:
            raise Error(ErrorCode.INTERNAL, "Synthesis connection failed") from exception
        if response.status_code == 401 or response.status_code == 403:
            raise Error(ErrorCode.INVALID_ARGUMENT, "Synthesis request rejected")
        if response.status_code == 404:
            raise Error(ErrorCode.NOT_FOUND, "Voice not found")
        if response.status_code == 429:
            raise Error(ErrorCode.RATE_LIMIT, "Synthesis rate limited")
        if response.status_code == 400:
            raise Error(ErrorCode.INVALID_ARGUMENT, "Synthesis request rejected")
        if response.status_code != 200:
            raise Error(ErrorCode.INVALID_RESPONSE, "Synthesis failed")
        pcm = response.content
        if not pcm or len(pcm) % 2 != 0:
            raise Error(ErrorCode.INVALID_RESPONSE, "Synthesis response malformed")
        return pcm

    @staticmethod
    def _is_elevenlabs_url(base_url: str) -> bool:
        """Detect ElevenLabs endpoints by URL (hostname or path marker)."""
        return "elevenlabs" in base_url.lower()

    @staticmethod
    def _resample_24k_to_16k(chunk: bytes) -> bytes:
        """Downsample PCM16 mono 24 kHz to 16 kHz by linear interpolation."""
        sample_count = len(chunk) // 2
        if sample_count == 0:
            return b""
        samples = struct.unpack(f"<{sample_count}h", chunk[: sample_count * 2])
        output_count = sample_count * 2 // 3
        output = [0] * output_count
        for index in range(output_count):
            position = index * 3 / 2
            left = int(position)
            fraction = position - left
            right = left + 1 if left + 1 < sample_count else left
            output[index] = int(samples[left] + (samples[right] - samples[left]) * fraction)
        return struct.pack(f"<{output_count}h", *output)

    async def _build_stream(
        self, config: messages_pb2.TranscribeConfig
    ) -> tuple[TranscriptionBackend, str | None, str, int, str | None]:
        """Validate config and build the backend with its stream settings."""
        if config.sample_rate_hz != TranscriptionsService.required_sample_rate_hz:
            raise Error(ErrorCode.INVALID_ARGUMENT, "Only 16000 Hz sample rate supported")
        language: str | None = None
        if config.HasField("language_code"):
            if not TranscriptionsService.language_pattern.match(config.language_code):
                raise Error(ErrorCode.INVALID_ARGUMENT, "Invalid language code")
            language = config.language_code
        model = config.model if config.HasField("model") and config.model.strip() else ""
        if not model:
            model = TranscriptionsService.default_model
        if config.HasField("vad_silence_ms"):
            vad_silence_ms = min(
                max(config.vad_silence_ms, TranscriptionsService.min_vad_silence_ms),
                TranscriptionsService.max_vad_silence_ms,
            )
        else:
            vad_silence_ms = TranscriptionsService.default_vad_silence_ms
        conversation_id: str | None = None
        if config.HasField("conversation_id"):
            try:
                UUID(config.conversation_id)
            except ValueError as exception:
                raise Error(ErrorCode.INVALID_ARGUMENT, "Invalid conversation id") from exception
            conversation_id = config.conversation_id
        if not config.HasField("provider_id"):
            raise Error(ErrorCode.INVALID_ARGUMENT, "provider_id is required")
        try:
            provider_id = UUID(config.provider_id)
        except ValueError as exception:
            raise Error(ErrorCode.INVALID_ARGUMENT, "Invalid provider id") from exception
        provider = await self._database.providers.get(provider_id)
        if provider is None:
            raise Error(ErrorCode.NOT_FOUND, "Provider not found")
        if provider.config.type == ProviderConfigType.OPENAI:
            base_url = await self._load_openai_base_url()
            return (
                OpenAiTranscriptionBackend(api_key=provider.config.api_key, base_url=base_url),
                language,
                model,
                vad_silence_ms,
                conversation_id,
            )
        if provider.config.type == ProviderConfigType.CUSTOM:
            if provider.config.api_key is None:
                raise Error(ErrorCode.INVALID_ARGUMENT, "Custom provider needs an api key")
            return (
                OpenAiTranscriptionBackend(
                    api_key=provider.config.api_key,
                    base_url=str(provider.config.base_url),
                ),
                language,
                model,
                vad_silence_ms,
                conversation_id,
            )
        raise Error(
            ErrorCode.NOT_SUPPORTED,
            f"Transcription not supported for provider type: {provider.config.type}",
        )

    async def _load_openai_base_url(self) -> str | None:
        """Load the OpenAI base URL preference, or None when absent."""
        preference = await self._database.preferences.get(PreferenceKey.OPEN_AI_BASE_URL)
        if preference is None:
            return None
        if preference.value.type != PreferenceValueType.STRING:
            raise Error(ErrorCode.INVALID_RESPONSE, "OpenAI base URL must be string type")
        return preference.value.value

    def _validate_chunk(self, chunk: bytes) -> None:
        """Validate one PCM16 mono 16 kHz audio chunk."""
        if (
            len(chunk) < TranscriptionsService.min_chunk_bytes
            or len(chunk) > TranscriptionsService.max_chunk_bytes
            or len(chunk) % 2 != 0
        ):
            self._logger.debug("invalid_audio_chunk", byte_count=len(chunk))
            raise Error(ErrorCode.INVALID_ARGUMENT, "Invalid audio chunk size")

    def _build_response(
        self, event: TranscriptionEvent, language: str | None
    ) -> messages_pb2.TranscribeResponse:
        """Build a transcript event response."""
        response = messages_pb2.TranscribeResponse(
            utterance_id=event.utterance_id,
            text=event.text,
            is_final=event.is_final,
            stability=1.0 if event.is_final else 0.5,
        )
        if language is not None:
            response.language = language
        return response
