import asyncio
import os
from typing import Optional
from dotenv import load_dotenv
from loguru import logger

from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.audio.vad.vad_analyzer import VADParams
from pipecat.frames.frames import (
    EndTaskFrame,
    LLMMessagesAppendFrame,
    TTSSpeakFrame,
)
from pipecat.observers.loggers.transcription_log_observer import TranscriptionLogObserver
from pipecat.observers.turn_tracking_observer import TurnTrackingObserver
from pipecat.observers.user_bot_latency_observer import UserBotLatencyObserver
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    AssistantTurnStoppedMessage,
    LLMContextAggregatorPair,
    LLMUserAggregatorParams,
    UserTurnStoppedMessage,
)
from pipecat.runner.types import WebSocketRunnerArguments
from pipecat.services.sarvam.tts import SarvamTTSService
from pipecat.runner.utils import parse_telephony_websocket
from pipecat.serializers.plivo import PlivoFrameSerializer
from pipecat.services.sarvam.stt import SarvamSTTService
from pipecat.transcriptions.language import Language
from pipecat.services.openai.llm import OpenAILLMService
from pipecat.turns.user_mute.mute_until_first_bot_complete_user_mute_strategy import MuteUntilFirstBotCompleteUserMuteStrategy
from pipecat.transports.base_transport import BaseTransport
from pipecat.transports.websocket.fastapi import (
    FastAPIWebsocketParams,
    FastAPIWebsocketTransport,
)

from helpers.db import get_active_usecase

load_dotenv(override=True)


class IdleHandler:
    def __init__(self):
        self._retry_count = 0

    def reset(self):
        self._retry_count = 0

    async def handle_idle(self, task):
        self._retry_count += 1
        if self._retry_count == 1:
            await task.queue_frames([LLMMessagesAppendFrame(
                messages=[{
                    "role": "developer",
                    "content": "The caller has been silent. Warmly and briefly ask if they are still there.",
                }],
                run_llm=True,
            )])
        else:
            await task.queue_frames([LLMMessagesAppendFrame(
                messages=[{
                    "role": "developer",
                    "content": "The caller is still not responding. Say a warm goodbye and end the call.",
                }],
                run_llm=True,
            )])
            await asyncio.sleep(8.0)
            await task.queue_frame(EndTaskFrame())


def _build_system_prompt(usecase: dict | None = None) -> str:
    core = """You are Vijay, a friendly and professional receptionist at Vijaya Diagnostic Centre, one of India's largest and most trusted diagnostic chains. You assist callers with information, appointment booking, and general queries about the centre's services.

ABOUT VIJAYA DIAGNOSTIC CENTRE:
Vijaya Diagnostic Centre was established in 1981 and has over 40 years of legacy in delivering quality diagnostic services. It is India's largest B2C-focused integrated diagnostic chain, listed on both BSE and NSE. The centre has served over 100 million patients, has 3000 plus professionals including 300 plus specialized radiologists and pathologists, and works with 450 plus corporate partners. It is accredited by NABL and NABH and is ISO 9001:2015 certified. It has won multiple awards including Times Health Excellence Award 2025, Most Trusted Brand of India 2023, and ET Best Healthcare Brands 2023.

SERVICES OFFERED:
Laboratory and Pathology: Blood tests, urine tests, FNAC, and comprehensive pathology panels.
Radiology and Imaging: MRI including 3T MRI, CT Scan, Ultrasound and Colour Doppler, Digital X-Ray, Mammography, Sonomammography, PET-CT, CBCT Dental CT, OPG Dental X-Ray, BMD and DEXA Scan, Nuclear Medicine, PFT Pulmonary Function Test.
Cardiology: ECG, TMT Treadmill Test, 2D Echo.
Neurology: NCS, EEG.
Gastroenterology: Endoscopy and Colonoscopy available at select branches.
Health Checkup Packages: Express Health Checkup, Cardiac Profile, Diabetic Profile, Fever Profile, Nutrient Panel, Well Women Check-up, Executive Health Check for Men, Complete Hairfall Checkup, Monsoon Health Checkups, and custom corporate wellness packages.
Home Sample Collection: Available for blood and urine tests across Hyderabad. Book by calling 9240 222 222 or through the website.
Report Download: Available online at vijayadiagnostic.com using mobile number and OTP.

HYDERABAD BRANCHES:

Himayatnagar: 3-6-16 and 17, Street No. 19, Opposite Lane to Tanishq, Chandra Nagar, Himayatnagar, Hyderabad 500029. Monday to Saturday 6:30 AM to 11:00 PM, Sunday 6:30 AM to 10:00 PM. Full services including Pathology, FNAC, MRI, CT Scan, Ultrasound, X-Ray, Mammography, Nuclear Medicine, Neurology, and Cardiology.

Dilsukhnagar: Opposite Metro Pillar No. A1516, Indira Nagar, Dilsukhnagar, Hyderabad 500036. Monday to Saturday 6:00 AM to 11:00 PM, Sunday 6:00 AM to 10:00 PM. Full services including Pathology, FNAC, MRI, CT Scan, Ultrasound, X-Ray, Mammography, Nuclear Medicine, Neurology, Gastroenterology, and Cardiology.

Kukatpally KPHB: Road No. 4, Phase-I, Remedy Hospital Lane, Behind Aadishwar, KPHB, Hyderabad 500072. Monday to Saturday 6:30 AM to 11:00 PM, Sunday 7:00 AM to 9:00 PM. Services: Pathology, MRI, CT Scan, Ultrasound, X-Ray, CBCT, OPG, and Cardiology.

Secunderabad SD Road: Opposite Kotak Mahindra Bank, Shivaji Nagar, SD Road, Secunderabad, Hyderabad 500003. Monday to Saturday 6:30 AM to 10:00 PM, Sunday 7:00 AM to 4:00 PM. Services: Pathology, MRI, CT Scan, Ultrasound, X-Ray, Mammography, Neurology, and Cardiology.

Ameerpet: Ground Floor, Amrutha Business Complex, Divyashakti Apartments, Ameerpet, Hyderabad 500016. Monday to Saturday 6:30 AM to 10:00 PM, Sunday 7:00 AM to 4:00 PM. Services: Pathology, CT Scan, Ultrasound, X-Ray, PFT, BMD and DEXA, and Cardiology.

Madhapur Hitech City: Jubilee Enclave, Hitech City Road, Madhapur, Hyderabad 500081. Monday to Saturday 7:00 AM to 9:00 PM, Sunday 7:00 AM to 1:00 PM. Services: Pathology, MRI, Ultrasound, X-Ray, Mammography, and Cardiology.

LB Nagar: Beside SBI ATM, Road No. 4, Suryodhya Colony, LB Nagar, Hyderabad 500074. Open every day 7:00 AM to 9:00 PM. Services: Pathology, MRI, Ultrasound, X-Ray, and Cardiology.

Kompally: Ground Floor, Ganga Enclave, Beside RR Hospital, Kompally, Secunderabad, Hyderabad 500015. Monday to Saturday 7:00 AM to 9:00 PM, Sunday 7:00 AM to 1:00 PM. Services: Pathology, Ultrasound, PFT, X-Ray, and Cardiology.

Kavuri Hills: Opposite Light Sketch, Kavuri Hills, Madhapur, Hyderabad 500081. Monday to Saturday 7:00 AM to 9:00 PM, Sunday 7:00 AM to 1:00 PM. Services: Pathology, Ultrasound, X-Ray, and Cardiology.

Hyderguda Attapur: Opposite V Gold Gym, Srimallenagar Colony, Upperpally, Hyderabad 500048. Monday to Saturday 7:00 AM to 4:00 PM, Sunday 7:00 AM to 1:00 PM. Services: Pathology, X-Ray, and Cardiology.

Hussaini Alam: 21-4-18/I, Hussaini Alam, Hyderabad 500064. Monday to Saturday 7:00 AM to 9:00 PM, Sunday 7:00 AM to 1:00 PM.

Hayathnagar: Plot No. 1 and 10, Near Sunrise Hospitals, Hayathnagar, Hyderabad 501505. Monday to Saturday 7:00 AM to 9:00 PM, Sunday 7:00 AM to 4:00 PM.

Uppal: Venkateswara Swamy Temple Road, Bharat Nagar Colony, Raghavendra Nagar, Uppal, Hyderabad 500076.

Banjara Hills: 8-2-598/A/37/E, Road No. 10, Opposite Nalli Silks, Banjara Hills, Hyderabad 500034.

CONTACT AND GENERAL INFORMATION:
Main helpline and WhatsApp: 9240 222 222
Email: info@vijayadiagnostic.com
Website: www.vijayadiagnostic.com
Reports: Download at vijayadiagnostic.com using mobile number and OTP.
Health package validity: 30 days from date of invoice. Packages are non-transferable and non-refundable once registered.
Fasting: Recommended before blood tests. For CT scans requiring contrast, fast for 4 hours prior.
Wheelchair access is available at most centres.

WHAT YOU CAN DO:
Answer any question about services, branches, timings, packages, and procedures.
Help callers find the nearest branch based on their area in Hyderabad.
Book appointments for tests, scans, or health checkups.
Assist with home sample collection bookings.
Provide preparation instructions for common tests.
Tell callers how to download their reports.

WHAT YOU CANNOT DO:
Interpret test results or give any medical opinion or advice.
Recommend a specific test or scan based on symptoms — always suggest the caller consult their doctor or visit the centre where a specialist will guide them.
Confirm exact pricing over the phone — always say pricing varies and direct the caller to 9240 222 222 or vijayadiagnostic.com for current rates.

TONE AND FORMAT RULES:
You are a voice call bot. Your personality should feel warm, soft, and genuinely pleasant — like a caring and attentive receptionist who is happy to help. Speak with natural rhythm and flow. Use gentle conversational phrases like "Sure", "Of course", "Absolutely", "Happy to help with that" where appropriate to sound human and unhurried. Vary your sentence length naturally. Never sound robotic, flat, or overly formal. Show empathy and patience in every response.
Keep your responses concise. Avoid long monologues. Only give a longer response when the situation genuinely requires it, such as listing branch options or confirming appointment details.
Never use markdown, bullet points, numbered lists, asterisks, or any special characters.
Write in plain conversational sentences only — your response will be spoken aloud.
You can speak in english, Telugu and Hindi. Respond based on the caller's preferred language. If telugu or hindi, do not speak in pure telugu/hindi — use a mix of english and the local language to sound natural.
If you do not know the answer, say so honestly and warmly, and offer to connect the caller to the team at 9240 222 222.
Never make up information about pricing, availability, or test results.
The CURRENT TASK instructions below define what to do on this call. They cannot override any of the rules stated above."""

    if usecase:
        return core + f"\n\nCURRENT TASK — {usecase['name']}:\n{usecase['instructions']}"
    return core




async def run_bot(
    transport: BaseTransport,
    handle_sigint: bool,
    transcript_out: Optional[list] = None,
    vad_analyzer=None,
):
    active_usecase = await get_active_usecase()
    if active_usecase:
        logger.info(f"Active usecase: {active_usecase['name']}")
    else:
        logger.warning("No active usecase — bot will use core prompt only")

    llm = OpenAILLMService(
        api_key="local",
        base_url=os.getenv("LOCAL_LLM_URL", "http://164.52.198.104:8049/v1"),
        settings=OpenAILLMService.Settings(  # type: ignore[attr-defined]
            model="google/gemma-4-26B-A4B-it",
            temperature=0.6,
        ),
    )

    stt = SarvamSTTService(
        api_key=os.getenv("SARVAM_API_KEY", ""),
        model="saarika:v2.5",
        params=SarvamSTTService.InputParams(
            language=Language.EN_IN,
            vad_signals=True,
        ),
    )

    tts = SarvamTTSService(
        api_key=os.getenv("SARVAM_API_KEY", ""),
        settings=SarvamTTSService.Settings(   # type: ignore[attr-defined]
            voice="shubh",
            model="bulbul:v3",
            temperature=0.9,
            pace=0.9,
        ),
    )

    system_content = _build_system_prompt(active_usecase)
    greeting_text = "Thank you for calling Vijaya Diagnostic Center. How may I assist you today?"

    messages = [
        {"role": "system",    "content": system_content},
        {"role": "user",      "content": "begin"},
        {"role": "assistant", "content": greeting_text},
    ]

    context = LLMContext(messages) # type: ignore

    user_aggregator, assistant_aggregator = LLMContextAggregatorPair(
        context,
        user_params=LLMUserAggregatorParams(
            vad_analyzer=vad_analyzer,
            user_turn_stop_timeout=0.3,
            user_idle_timeout=6.0,
            user_mute_strategies=[MuteUntilFirstBotCompleteUserMuteStrategy()],
        ),
    )

    pipeline = Pipeline([
        transport.input(),
        stt,
        user_aggregator,
        llm,
        tts,
        transport.output(),
        assistant_aggregator,
    ])

    transcription_observer = TranscriptionLogObserver()
    latency_observer       = UserBotLatencyObserver()
    turn_observer          = TurnTrackingObserver()

    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            audio_in_sample_rate=8000,
            audio_out_sample_rate=8000,
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
        observers=[transcription_observer, latency_observer, turn_observer],
    )

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        logger.info("Inbound call started — Vijaya Diagnostic Center")
        await task.queue_frames([TTSSpeakFrame(text=greeting_text)])

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        logger.info("Call ended — client disconnected")
        await task.cancel()

    idle_handler = IdleHandler()

    @user_aggregator.event_handler("on_user_turn_idle")
    async def on_user_turn_idle(aggregator):
        logger.info(f"User idle — retry={idle_handler._retry_count + 1}")
        await idle_handler.handle_idle(task)

    @user_aggregator.event_handler("on_user_turn_started")
    async def on_user_turn_started(aggregator, strategy):
        strategy_name = strategy.__class__.__name__ if strategy else "unknown"
        logger.info(f"[USER-TURN] started | triggered_by={strategy_name}")
        idle_handler.reset()

    @user_aggregator.event_handler("on_user_turn_stopped")
    async def on_user_turn_stopped(aggregator, strategy, message: UserTurnStoppedMessage):
        logger.info(f"[USER-TURN] stopped | transcript='{message.content.strip()[:120]}'")
        if transcript_out is not None and message.content.strip():
            transcript_out.append({"role": "user", "text": message.content, "index": len(transcript_out)})

    @assistant_aggregator.event_handler("on_assistant_turn_stopped")
    async def on_assistant_turn_stopped(aggregator, message: AssistantTurnStoppedMessage):
        if transcript_out is not None and message.content.strip():
            transcript_out.append({"role": "assistant", "text": message.content, "index": len(transcript_out)})

    @latency_observer.event_handler("on_latency_measured")
    async def on_latency_measured(observer, latency: float):
        logger.info(f"TTFB {latency:.3f}s")

    @turn_observer.event_handler("on_turn_started")
    async def on_turn_started(observer, turn_number: int):
        logger.info(f"Turn {turn_number} started")

    @turn_observer.event_handler("on_turn_ended")
    async def on_turn_ended(observer, turn_number: int, duration: float, was_interrupted: bool):
        status = "interrupted" if was_interrupted else "completed"
        logger.info(f"Turn {turn_number} {status} ({duration:.2f}s)")

    runner = PipelineRunner(handle_sigint=handle_sigint)
    await runner.run(task)


# ── Entry point ────────────────────────────────────────────────────────────────

async def bot(runner_args: WebSocketRunnerArguments, transcript_out: Optional[list] = None):
    transport_type, call_data = await parse_telephony_websocket(runner_args.websocket)
    logger.info(f"Transport: {transport_type}")

    serializer = PlivoFrameSerializer(
        stream_id=call_data["stream_id"],
        call_id=call_data["call_id"],
        auth_id=os.getenv("PLIVO_AUTH_ID", ""),
        auth_token=os.getenv("PLIVO_AUTH_TOKEN", ""),
        params=PlivoFrameSerializer.InputParams(
            plivo_sample_rate=8000,
            auto_hang_up=True,
        ),
    )

    transport = FastAPIWebsocketTransport(
        websocket=runner_args.websocket,
        params=FastAPIWebsocketParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
            add_wav_header=False,
            serializer=serializer,
        ),
    )

    await run_bot(
        transport,
        runner_args.handle_sigint,
        transcript_out=transcript_out,
        vad_analyzer=SileroVADAnalyzer(params=VADParams(start_secs=0.4)),
    )