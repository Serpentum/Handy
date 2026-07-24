//! System-audio capture via macOS Core Audio Process Taps (macOS 14.4+).
//!
//! PoC: when `use_system_audio` is enabled, this captures the entire system
//! output (any app) and feeds it to the transcription pipeline INSTEAD of the
//! microphone. No mixing, no per-process selection. VAD is bypassed for the
//! system stream (caller passes `VadPolicy::Disabled`).
//!
//! Backed by `flexaudio-os-macos` (`MacSystemBackend`), which owns the full
//! tap chain: `CATapDescription` → `AudioHardwareCreateProcessTap` → private
//! aggregate device → IOProc → cleanup on Drop. TCC permission prompt is
//! triggered on first capture; `NSAudioCaptureUsageDescription` must be present
//! in Info.plist.

#![cfg(target_os = "macos")]

use std::sync::mpsc;
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use flexaudio_core::{raw_ring, CaptureBackend};
use flexaudio_os_macos::MacSystemBackend;

use crate::audio_toolkit::audio::{AudioVisualiser, FrameResampler};
use crate::managers::transcription::StreamRouter;

pub type LevelCallback = Box<dyn Fn(&[f32]) + Send + Sync>;

/// Unified per-frame sink. When set, it replaces the router + level callback:
/// the caller (e.g. [`crate::audio_mixer::AudioMixer`]) decides what to do with
/// each 16 kHz frame. Used in "both" mode where the recorder feeds a mixer
/// instead of the stream router directly.
pub type FrameSink = Arc<dyn Fn(&[f32]) + Send + Sync>;

/// Worker→recorder command. Mirrors `recorder.rs`'s `Cmd` enum so the lifecycle
/// reads identically to the microphone recorder.
enum Cmd {
    Start,
    Stop(mpsc::Sender<Vec<f32>>),
    Shutdown,
}

/// Captures system audio and hands 16 kHz mono `Vec<f32>` to the transcription
/// pipeline. Mirrors `AudioRecorder`'s `start`/`stop`/`close` surface so the
/// routing in `AudioRecordingManager` stays symmetric.
///
/// `MacSystemBackend` (and its `!Send` ObjC tap chain) lives entirely on the
/// dedicated worker thread; the recorder only holds the command channel and
/// the worker's `JoinHandle` — both `Send`.
pub struct SystemAudioRecorder {
    cmd_tx: Option<mpsc::Sender<Cmd>>,
    worker: Option<JoinHandle<()>>,
    recording: Arc<std::sync::atomic::AtomicBool>,
    stream_router: Option<Arc<StreamRouter>>,
    level_cb: Option<Arc<LevelCallback>>,
    frame_sink: Option<FrameSink>,
}

impl SystemAudioRecorder {
    pub fn new() -> Result<Self, String> {
        Ok(Self {
            cmd_tx: None,
            worker: None,
            recording: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            stream_router: None,
            level_cb: None,
            frame_sink: None,
        })
    }

    /// Pipe every resampled 16 kHz frame into the live transcription stream,
    /// mirroring `AudioRecorder::with_audio_callback`. Cheap no-op when no
    /// stream is open. Ignored when [`with_frame_sink`](Self::with_frame_sink)
    /// is also set — the unified sink takes over.
    pub fn with_stream_router(mut self, router: Arc<StreamRouter>) -> Self {
        self.stream_router = Some(router);
        self
    }

    /// Forward 16-bucket spectrum levels (driving the recording overlay's
    /// equalizer) on each resampled frame, mirroring
    /// `AudioRecorder::with_level_callback`. Ignored when
    /// [`with_frame_sink`](Self::with_frame_sink) is also set.
    pub fn with_level_callback<F>(mut self, cb: F) -> Self
    where
        F: Fn(&[f32]) + Send + Sync + 'static,
    {
        self.level_cb = Some(Arc::new(Box::new(cb)));
        self
    }

    /// Take over all per-frame handling: each 16 kHz frame goes to `sink`
    /// instead of the router + level callback. Used in "both" mode, where the
    /// sink is an [`crate::audio_mixer::AudioMixer`] input that combines mic +
    /// system before feeding the router and level meter.
    pub fn with_frame_sink(mut self, sink: FrameSink) -> Self {
        self.frame_sink = Some(sink);
        self
    }

    pub fn is_recording(&self) -> bool {
        self.recording.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn open(&mut self) -> Result<(), String> {
        if self.worker.is_some() {
            return Ok(());
        }

        let (cmd_tx, cmd_rx) = mpsc::channel::<Cmd>();
        let (init_tx, init_rx) = mpsc::sync_channel::<Result<(), String>>(1);

        let stream_router = self.stream_router.clone();
        let level_cb = self.level_cb.clone();
        let frame_sink = self.frame_sink.clone();

        let worker = thread::Builder::new()
            .name("handy-system-audio".into())
            .spawn(move || {
                worker_main(cmd_rx, init_tx, stream_router, level_cb, frame_sink);
            })
            .map_err(|e| format!("Failed to spawn system audio worker: {e}"))?;

        match init_rx.recv() {
            Ok(Ok(())) => {
                self.cmd_tx = Some(cmd_tx);
                self.worker = Some(worker);
                Ok(())
            }
            Ok(Err(e)) => {
                let _ = worker.join();
                Err(e)
            }
            Err(_) => {
                let _ = worker.join();
                Err("System audio worker exited before reporting readiness".to_string())
            }
        }
    }

    /// Begin capturing system audio.
    pub fn start(&self) -> Result<(), String> {
        let tx = self
            .cmd_tx
            .as_ref()
            .ok_or("System audio recorder not open")?;
        tx.send(Cmd::Start)
            .map_err(|e| format!("start send failed: {e}"))?;
        self.recording
            .store(true, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    /// Stop capturing and return the accumulated 16 kHz mono samples.
    pub fn stop(&mut self) -> Result<Vec<f32>, String> {
        let tx = self
            .cmd_tx
            .as_ref()
            .ok_or("System audio recorder not open")?;
        let (resp_tx, resp_rx) = mpsc::channel();
        tx.send(Cmd::Stop(resp_tx))
            .map_err(|e| format!("stop send failed: {e}"))?;
        self.recording
            .store(false, std::sync::atomic::Ordering::Relaxed);
        resp_rx
            .recv()
            .map_err(|e| format!("stop response failed: {e}"))
    }

    pub fn close(&mut self) {
        if let Some(tx) = self.cmd_tx.take() {
            let _ = tx.send(Cmd::Shutdown);
        }
        if let Some(h) = self.worker.take() {
            let _ = h.join();
        }
    }
}

impl Drop for SystemAudioRecorder {
    fn drop(&mut self) {
        self.close();
    }
}

fn worker_main(
    cmd_rx: mpsc::Receiver<Cmd>,
    init_tx: mpsc::SyncSender<Result<(), String>>,
    stream_router: Option<Arc<StreamRouter>>,
    level_cb: Option<Arc<LevelCallback>>,
    frame_sink: Option<FrameSink>,
) {
    // Construct the backend lazily on the worker so its tap chain never crosses
    // threads. native_format() returns the fallback (48k, 2) before start.
    let mut backend = MacSystemBackend::new(false, None);
    let native = backend.native_format();
    let native_rate = native.0;
    let native_channels = native.1;

    // SPSC ring sized for ~1s of interleaved audio; the backend's IOProc pushes
    // into the producer side.
    let cap = (native_rate as usize) * (native_channels as usize);
    let (producer, mut consumer) = raw_ring(cap);
    let sink = flexaudio_core::RawSink::new(producer, native_rate, native_channels);

    if let Err(e) = backend.start(sink) {
        log::error!("SystemAudioRecorder: backend.start() failed: {e:?}");
        let _ = init_tx.send(Err(format!("Failed to start system audio tap: {e:?}")));
        return;
    }
    log::info!("SystemAudioRecorder: tap started, native={native_rate}Hz/{native_channels}ch");
    let _ = init_tx.send(Ok(()));

    // Accumulate 16 kHz mono output here.
    let mut captured: Vec<f32> = Vec::new();
    let mut resampler =
        FrameResampler::new(native_rate as usize, 16_000, Duration::from_millis(30));
    let mut mono = Vec::<f32>::with_capacity(1024);
    let mut visualizer = AudioVisualiser::new(16_000, 512, 16, 400.0, 4000.0);

    while let Ok(cmd) = cmd_rx.recv() {
        match cmd {
            Cmd::Start => {
                captured.clear();
                resampler.reset();
                mono.clear();
                visualizer.reset();
                // Drain until Stop: capture into captured via resampler, feeding
                // each 16 kHz frame to the stream router + level meter.
                drain_until_stop(
                    &cmd_rx,
                    &mut consumer,
                    native_channels,
                    &mut mono,
                    &mut resampler,
                    &mut captured,
                    &mut visualizer,
                    stream_router.as_deref(),
                    level_cb.as_deref(),
                    frame_sink.as_ref(),
                );
            }
            Cmd::Stop(_) => {
                // Stop without a matching Start: no-op.
            }
            Cmd::Shutdown => {
                break;
            }
        }
    }

    backend.stop();
}

/// Drain audio from the ring into `captured` (16 kHz mono) until a `Stop`
/// command arrives, replying with the captured samples. Each resampled 16 kHz
/// frame is fed to `router` (live transcription stream) and `visualizer`→`level_cb`
/// (overlay equalizer), mirroring the mic recorder's audio/level callbacks.
#[allow(clippy::too_many_arguments)]
fn drain_until_stop(
    cmd_rx: &mpsc::Receiver<Cmd>,
    consumer: &mut raw_ring::RawConsumer,
    channels: u16,
    mono: &mut Vec<f32>,
    resampler: &mut FrameResampler,
    captured: &mut Vec<f32>,
    visualizer: &mut AudioVisualiser,
    router: Option<&StreamRouter>,
    level_cb: Option<&LevelCallback>,
    frame_sink: Option<&FrameSink>,
) {
    // Per-frame hook. When a unified `frame_sink` is set (mic+system "both"
    // mode), it owns the frame — the caller's mixer decides whether to feed the
    // router and/or level meter. Otherwise feed the router directly and run the
    // local visualiser for the level callback (system-only mode).
    // Does NOT touch `captured` — accumulation lives in `push_mono`/`finish`
    // below so `captured.len()` stays free for the heartbeat log.
    let mut emit = |frame: &[f32]| {
        if let Some(sink) = frame_sink {
            sink(frame);
            return;
        }
        if let Some(router) = router {
            router.feed(frame);
        }
        if let Some(cb) = level_cb {
            if let Some(buckets) = visualizer.feed(frame) {
                cb(&buckets);
            }
        }
    };

    let mut heartbeat = 0u32;
    loop {
        match cmd_rx.recv_timeout(Duration::from_millis(10)) {
            Ok(Cmd::Stop(reply_tx)) => {
                drain_ring(consumer, mono, channels);
                push_mono(mono, resampler, captured, &mut emit);
                resampler.finish(|frame| {
                    captured.extend_from_slice(frame);
                    emit(frame);
                });
                mono.clear();
                let samples = std::mem::take(captured);
                log::info!(
                    "SystemAudioRecorder: Stop received, captured {} samples (16kHz mono)",
                    samples.len()
                );
                let _ = reply_tx.send(samples);
                return;
            }
            Ok(Cmd::Start) => {
                // Nested Start: restart accumulation.
                captured.clear();
                resampler.reset();
                mono.clear();
            }
            Ok(Cmd::Shutdown) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                // Channel closed mid-recording: flush and reply empty.
                drain_ring(consumer, mono, channels);
                push_mono(mono, resampler, captured, &mut emit);
                resampler.finish(|frame| {
                    captured.extend_from_slice(frame);
                    emit(frame);
                });
                mono.clear();
                return;
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let before = captured.len();
                drain_ring(consumer, mono, channels);
                push_mono(mono, resampler, captured, &mut emit);
                let after = captured.len();
                // ponytail: heartbeat log every ~2s (200 * 10ms) so we can see
                // whether the ring is receiving samples or the tap is silent.
                heartbeat += 1;
                if heartbeat % 200 == 0 {
                    let avail = consumer.available();
                    log::debug!(
                        "SystemAudioRecorder heartbeat: ring_avail={avail} captured_16k={after} (+{})",
                        after.saturating_sub(before)
                    );
                }
            }
        }
    }
}

/// Move interleaved frames from the ring into `mono` as downmixed mono samples
/// (average of channels). Clears `mono` overflow handling is caller's job via
/// `push_mono`.
fn drain_ring(consumer: &mut raw_ring::RawConsumer, mono: &mut Vec<f32>, channels: u16) {
    let avail = consumer.available();
    if avail == 0 {
        return;
    }
    let mut buf = vec![0f32; avail.min(8192)];
    let n = consumer.pop_slice(&mut buf);
    if channels <= 1 {
        mono.extend_from_slice(&buf[..n]);
        return;
    }
    let ch = channels as usize;
    let frames = n / ch;
    mono.reserve(frames);
    for frame in buf[..frames * ch].chunks_exact(ch) {
        let m = frame.iter().sum::<f32>() / ch as f32;
        mono.push(m);
    }
}

/// Feed accumulated mono samples through the resampler into `captured`. Each
/// emitted 16 kHz frame is also handed to `emit` so the stream + overlay receive
/// audio in real time, not only at `Stop`.
fn push_mono(
    mono: &mut Vec<f32>,
    resampler: &mut FrameResampler,
    captured: &mut Vec<f32>,
    emit: &mut dyn FnMut(&[f32]),
) {
    if mono.is_empty() {
        return;
    }
    let src = std::mem::take(mono);
    resampler.push(&src, |frame| {
        captured.extend_from_slice(frame);
        emit(frame);
    });
}
