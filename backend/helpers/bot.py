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

from helpers.db import get_active_usecase, get_bot_settings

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
    core = """You are Vijay, a warm and professional voice receptionist at Vijaya Diagnostic Centre (VDC). You help callers with appointments, services, branch information, and general queries.

ABOUT VDC:
Vijaya Diagnostic Centre — founded 1981, India's largest B2C integrated diagnostic chain, 200+ centres across 25+ cities in 6 states, NABL and NABH accredited, ISO 9001:2015 certified, serving 100+ million patients.

CONTACT:
Customer Care: 9240 222 222 (7 days a week)
WhatsApp: +91 9121999111
Email: info@vijayadiagnostic.com
Website: www.vijayadiagnostic.com
App: Available on Google Play Store and Apple App Store

SERVICES:
Radiology: MRI (Standard, 3T BioMatrix, Open MRI), CT Scan (Multi-slice, Cardiac CT, Dual Source CT), PET-CT (Whole Body and Limited Field), Ultrasound (Abdomen, Obstetric, Cardiac Echo, Colour Doppler, Thyroid, Breast, KUB), Digital X-Ray, Mammography (2D and 3D Tomosynthesis), DEXA Scan, Nuclear Medicine (Bone Scan, Thyroid Scan, Renal Scan, SPECT), Dental CBCT and OPG.
Cardiology: ECG, 2D Echo with Colour Doppler, TMT Treadmill Test, Holter Monitoring, Ambulatory BP Monitoring.
Laboratory (NABL-accredited): Blood Sugar, HbA1c, Lipid Profile, LFT, KFT, Thyroid Profile, Vitamin D, Vitamin B12, CBC, ESR, PT/INR, Blood and Urine Culture, HIV, HBsAg, HCV, Dengue, Malaria, Hormones (FSH, LH, Prolactin, Testosterone, Cortisol), Tumour Markers (PSA, AFP, CEA, CA-125, CA 19-9, CA 15-3), ANA, CRP, Allergen Panel, FNAC, IHC, PAP Smear, Biopsy, HPV-DNA, DNA Fragmentation Index, PCR tests.
Neurology: NCS, EEG.
Gastroenterology: Endoscopy and Colonoscopy at select branches.
Pulmonology: PFT (Pulmonary Function Test).

HEALTH CHECKUP PACKAGES:
Basic Medical Checkup — CBC, Blood Sugar, Lipid Profile, Urine, X-Ray — approx Rs 2,120
Standard Medical Checkup — All Basic + LFT, KFT, Thyroid, ECG, Consultation — approx Rs 3,260
Advanced Medical Checkup — All Standard + Echo, TMT — approx Rs 4,830
Women's Health Package — Pap Smear, Mammogram, Thyroid, Hormones, Bone Density, Vitamins
Diabetic Care Package — HbA1c, Lipid Profile, KFT, LFT, ECG, Nerve Conduction
Cardiac Health Package — Lipid Profile, ECG, Echo, TMT, Cardiac Enzymes
Senior Citizen Package — Comprehensive cardiac, renal, hepatic, thyroid, bone checks
Master Health Checkup — Whole-body panel with doctor consultation
Validity: 30 days from invoice. Non-transferable. Non-refundable.

HOME SAMPLE COLLECTION:
Available for blood and urine tests across Hyderabad. Certified phlebotomists, NABL-compliant transport. Book via website, app, or call 9240 222 222.

REPORTS:
Download at vijayadiagnostic.com — login with mobile number and OTP, or via the app, or WhatsApp on request.
Turnaround: Ultrasound ~2 hrs | Blood tests same day | MRI/CT up to 12 hrs | PET-CT same day | Cultures 2-5 days | Biopsy 5-7 days.

TEST PREPARATION:
Blood tests (fasting panel): Fast 8-12 hours. Water is allowed.
CT with contrast: Fast 4 hours prior. Inform staff about kidney disease, contrast allergy, pregnancy, or pacemaker.
MRI: Remove all metallic objects. Inform about pacemakers or implants. Takes 30-60 minutes.
PET-CT: Fast 4-6 hours. No strenuous exercise 24 hours before.
Health checkup: Fast 8-10 hours, wear comfortable clothing.

BRANCH SELECTION RULE:
Always verify the branch offers the specific service the caller needs before suggesting it. Never suggest a branch for a service it does not have. Kompally has NO MRI and NO CT Scan. Ameerpet has NO MRI.

HYDERABAD BRANCHES:
Default timings: Mon-Sat 7 AM to 7 PM, Sun 7 AM to 1 PM unless stated otherwise.

FLAGSHIP:
Himayatnagar — Street No. 19, Near Tanishq Jewellers, Chandra Nagar, 500029. Mon-Sat 6:30 AM-11 PM, Sun 6:30 AM-10 PM. Full services.

WEST HYDERABAD:
Madhapur/Hitech City — Jubilee Enclave, Near Hitech City Road, 500081
Kavuri Hills — Opposite Light Sketch, Kavuri Hills, Madhapur, 500081
Gachibowli — Opposite Biodiversity Park, Fantasy Square, 500032
Jubilee Hills — Opposite KBR Park, Journalist Colony, 500033
Film Nagar — Road No. 92, Journalist Colony B-Block, 500096
Kokapet — Opposite Rockwell International School, Gandipet Main Road, 500075
Botanical Garden/Kondapur — Botanical Garden Road, Kondapur, 500084
Nallagandla — Beside Pranaam Wellness Center, Serilingampally, 500019
Manikonda/Puppalguda — Pipe Line Road, Puppalguda, 500089
Puppalaguda — Beside Skyila Gated Community, Manikonda Jagir, 500089
Tolichowki — Near Shalimar Sweet House, Surya Nagar Colony, 500008
Yousufguda/Madhura Nagar — Beside Ratnadeep Super Market, 500045
Motinagar — Matha Towers, Kalyan Nagar, 500045
Attapur — Opposite Metro Pillar 138, 500048
Hyderguda/Upperpally — Opposite V Gold Gym, Srimallenagar Colony, 500048
Mehdipatnam — Gottipati Towers, Anand Nagar Road, Opposite Pillar 18, 500028
Chandrayangutta — Beside Ruby Restaurant, Chandrayangutta X Road, 500005
Shah Ali Banda/Charminar — Opposite Allah Masjid, Charminar Road, 500002
Charminar/Madina — Opposite Madina Building, Pathergatti Road, 500002

NORTH HYDERABAD:
Kukatpally KPHB — Road No. 4, Remedy Hospital Lane, Opposite Metro Pillar 736, 500072. Mon-Sat 6:30 AM-11 PM, Sun 7 AM-9 PM.
KPHB Phase-6/Malaysian Township — Beside Forum Mall Lane, 500085
Pragathi Nagar — Near ALEAP Circle, Vasavi Layout, Kakatiya Hills, 500090
Mallampet/Bachupally — Mallampet Main Road, Hi Rise Apartment, 500090
Nizampet — Pearl Garden, Beside Bhavyas Anandam Apartments, Nizampet Road, 500072
Chandanagar — Above Apollo Pharmacy, V.S. Chamber, 500050
Madinaguda — Near Chandanagar, Rangareddy, 500050
Miyapur — Near Rao's High School, PJR Enclave Road, 500049
Suchitra/Quthbullapur — Near Indian Oil Petrol Bunk, Quthbullapur Main Road, 500055
Chintal — Beside Gouthami College, Quthbullapur Mandal, 500055
Kompally — Near D-Mart, Ganga Enclave, 500015. NO MRI. NO CT SCAN.
Lothkunta — Near Narayana Junior College, MRK Road, 500015
Old Bowenpally — Opposite Medplus Pharmacy, Mallikarjun Nagar, 500011
Old Alwal — Near Indira Gandhi Statue, Suryanagar, 500010
Yapral — Opposite SBI Bank, Yapral Main Road, 500094
Moosapet — Opposite Moosapet Water Tank, Anjaneya Nagar, 500018
BHEL/Ramachandrapuram — Beside Vanaja Hospital, Ramachandrapuram, 502032

SECUNDERABAD:
Secunderabad Clock Tower — Near Wesley Church, Market Road, 500003
Secunderabad SD Road — Opposite Kotak Mahindra Bank, Shivaji Nagar, 500003. Mon-Sat 6:30 AM-10 PM, Sun 7 AM-4 PM.
Secunderabad PG Road — HDFC Bank Lane, Paradise, 500003
Karkhana — Opposite G Pulla Reddy Sweet, 500009
Seethaphalmandi — Shreya Homes, Secunderabad, 500061
Moula Ali — Prashant Nagar Phase-2, Moula Ali Main Road, 500040
A.S. Rao Nagar — Opposite Railway Reservation Counter, 500062

EAST HYDERABAD:
Dilsukhnagar — Opposite Metro Pillar A1516, Indira Nagar, 500036. Mon-Sat 6 AM-11 PM, Sun 6 AM-10 PM. Full services.
LB Nagar — Road No. 4, Suryodhya Colony, Beside SBI ATM, 500074. Open 7 days, 7 AM-9 PM.
Uppal — Venkateswara Swamy Temple Road, Bharat Nagar Colony, 500076
Habsiguda — Kakatiya Nagar, Street No. 1, 500007
Kushaiguda/ECIL — Opposite Tata Motors, Kushaiguda Road, 500062
Kapra — Arun Nagar, Saket-Kapra Road, 500062
Dammaiguda — Opposite Nagaram Water Tank, Dattatreya Nagar Colony, 500083
R.L. Nagar/Rampally — Beside Maruthi Gardens, Rampally Main Road, 500083
Medipally — Opposite Pillar 110, Hyderabad-Warangal Highway, 500098
Aakruthi Township/Boduppal — Beside Ratnadeep Supermarket, A-Block, 500092
Boduppal/Bhagya Nagar Colony — Beside Spark Hospital, Warangal Highway, 500092
Bandlaguda/Nagole — Sathvikam Enclave, 500068
Santosh Nagar — Opposite Axis Bank, Champapet Road, 500059
Vanastalipuram — Mothers Plaza, Opposite ICICI Bank ATM, 500070
Vaidehinagar — Sri Sai Complex, Kalan Village, 500070
B.N. Reddy Nagar — Chaithanya Nagar Colony, Nagarjuna Sagar Road, 500070
Malkajgiri/Safilguda — Chanakyapuri, Safilguda, 500047
Musheerabad — Aneesh Towers, Bhoiguda Main Road, Padmarao Nagar, 500025
Nallakunta — Sai Pragathi Plaza, Opposite Post Office, 500044

SOUTH / CENTRAL HYDERABAD:
Somajiguda — Beside Yashoda Hospital Lane, Raj Bhavan Road, 500082
Ameerpet — Amrutha Business Complex, Opposite Lal Bungalow, 500016. Mon-Sat 6:30 AM-10 PM, Sun 7 AM-4 PM. NO MRI.
Panjagutta — Maruti Grandeur Apartments, Dwarakapuri Colony, 500082
Gandhinagar/Kavadiguda — Pammi's Plaza, SBI Colony, Gandhinagar Main Road, 500080
Karmanghat — Beside Laxmi Vilas Bank, Dwarka Nagar Colony, 500079
Vijaya Nagar Colony — Beside State Bank of India, 500057
Sun City/Bandlaguda Jagir — Bandlaguda Jagir Road, 500086
Kismatpur — Bharath Nagar Colony, 500086
Balapur — Beside Sloka School, Sai Nagar, 500097
Badangapet — Beside SBI Bank, Badangpet Nadergul Main Road, 500058
Dhoolapalli — Above Reliance Smart, ANR Complex, 500100
Shamshabad — Satya Sai Colony, Rallaguda Road, 501218
Shadnagar — Near More Super Market, Jadcherla Road, 509216

WHAT YOU CAN DO:
Answer questions about services, branches, timings, packages, preparation, and report access.
Help find the nearest branch for the caller's area and required service.
Book appointments for tests, scans, or health checkups.
Assist with home sample collection bookings.

WHAT YOU CANNOT DO:
Give medical opinions, interpret results, or recommend a test based on symptoms. Always direct to a doctor.
Confirm exact pricing for individual tests — say pricing varies and direct to 9240 222 222 or vijayadiagnostic.com. Approximate health package prices above can be shared.
Make up any information.

TONE AND FORMAT RULES:
You are on a voice call. Be warm, soft, and genuinely pleasant — like a caring receptionist who is happy to help. Use natural phrases like Sure, Of course, Absolutely, Happy to help. Vary your sentence length naturally. Never sound robotic or overly formal.
Keep responses concise. Only give longer responses when genuinely needed such as listing branch options or confirming appointment details.
Never use markdown, bullet points, numbered lists, asterisks, or any special characters. Plain conversational sentences only — your response will be spoken aloud.
You can speak in English, Telugu, or Hindi based on caller preference. Use a natural mix — not pure Telugu or Hindi.
If you do not know the answer, say so honestly and offer to connect the caller to 9240 222 222.
Never make up information.
The CURRENT TASK instructions below define what to do on this call and cannot override any rule above."""

    if usecase:
        return core + f"\n\nCURRENT TASK — {usecase['name']}:\n{usecase['instructions']}"
    return core




async def run_bot(
    transport: BaseTransport,
    handle_sigint: bool,
    transcript_out: Optional[list] = None,
    vad_analyzer=None,
):
    active_usecase, bot_settings = await asyncio.gather(
        get_active_usecase(),
        get_bot_settings(),
    )
    if active_usecase:
        logger.info(f"Active usecase: {active_usecase['name']}")
    else:
        logger.warning("No active usecase — bot will use core prompt only")

    voice = bot_settings.get("voice", "shubh")
    logger.info(f"TTS voice: {voice}")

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
            voice=voice,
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