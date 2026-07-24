//! Live mix of two 16 kHz mono sources (microphone + system audio) into a single
//! frame stream that feeds [`StreamRouter`] and the overlay level meter.
//!
//! Each source owns a clonable `FrameSink` (`Arc<dyn Fn>`) it calls per
//! resampled 30 ms frame. The mixer time-aligns the two buffers by frame count
//! and emits one mixed frame whenever both have at least `FRAME` samples. An
//! anti-growth guard forces an emit (zero-padding the lagging side) when one
//! buffer reaches `MAX_LATENCY` while the other is still short — so a stalled
//! source can't accumulate unbounded.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

/// 30 ms @ 16 kHz.
const FRAME: usize = 480;
/// 90 ms of lead before the anti-growth guard fires.
const MAX_LATENCY: usize = FRAME * 3;

type FrameCb = Box<dyn Fn(&[f32]) + Send + Sync>;

pub type FrameSink = Arc<dyn Fn(&[f32]) + Send + Sync>;

struct MixerState {
    mic: VecDeque<f32>,
    sys: VecDeque<f32>,
    frame_cb: FrameCb,
}

pub struct AudioMixer {
    state: Arc<Mutex<MixerState>>,
}

impl AudioMixer {
    pub fn new<F>(frame_cb: F) -> Self
    where
        F: Fn(&[f32]) + Send + Sync + 'static,
    {
        Self {
            state: Arc::new(Mutex::new(MixerState {
                mic: VecDeque::with_capacity(FRAME * 4),
                sys: VecDeque::with_capacity(FRAME * 4),
                frame_cb: Box::new(frame_cb),
            })),
        }
    }

    /// Sink for microphone frames. Cheap to clone; safe to call from the mic
    /// recorder's consumer thread.
    pub fn mic_sink(&self) -> FrameSink {
        let state = Arc::clone(&self.state);
        Arc::new(move |frame: &[f32]| {
            push_and_emit(&state, Side::Mic, frame);
        })
    }

    /// Sink for system-audio frames. Cheap to clone; safe to call from the
    /// system recorder's worker thread.
    pub fn sys_sink(&self) -> FrameSink {
        let state = Arc::clone(&self.state);
        Arc::new(move |frame: &[f32]| {
            push_and_emit(&state, Side::Sys, frame);
        })
    }

    /// Offline mix of two complete recordings (used for the final WAV on stop).
    /// Sample-sum with clip protection, length-aligned to the shorter side.
    pub fn mix_buffers(mic: &[f32], sys: &[f32]) -> Vec<f32> {
        let n = mic.len().min(sys.len());
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            out.push(((mic[i] + sys[i]) * 0.5).clamp(-1.0, 1.0));
        }
        out
    }
}

#[derive(Clone, Copy)]
enum Side {
    Mic,
    Sys,
}

fn push_and_emit(state: &Arc<Mutex<MixerState>>, side: Side, frame: &[f32]) {
    let mut s = match state.lock() {
        Ok(guard) => guard,
        Err(_) => return,
    };
    let buf = match side {
        Side::Mic => &mut s.mic,
        Side::Sys => &mut s.sys,
    };
    buf.extend(frame);
    try_emit(&mut s);
}

/// Emit as many aligned `FRAME`-sized mixed frames as the two buffers allow.
/// If one side has crossed `MAX_LATENCY` while the other is still short,
/// zero-pad the short side up to `FRAME` and emit once (repeats until the
/// overlong side drains under the threshold).
fn try_emit(s: &mut MixerState) {
    loop {
        let mic_len = s.mic.len();
        let sys_len = s.sys.len();

        if mic_len >= FRAME && sys_len >= FRAME {
            emit_aligned(s);
            continue;
        }

        let mic_over = mic_len >= MAX_LATENCY;
        let sys_over = sys_len >= MAX_LATENCY;
        if mic_over && sys_len < FRAME {
            // Mic is overlong, sys is the lagging (short) side.
            emit_padded(s, Side::Sys);
            continue;
        }
        if sys_over && mic_len < FRAME {
            // Sys is overlong, mic is the lagging (short) side.
            emit_padded(s, Side::Mic);
            continue;
        }

        break;
    }
}

fn emit_aligned(s: &mut MixerState) {
    let mut mixed = [0f32; FRAME];
    // VecDeque front-then-back split; copy out one frame from each side without
    // a single allocation.
    for (i, slot) in mixed.iter_mut().enumerate() {
        let m = s.mic[i];
        let g = s.sys[i];
        *slot = ((m + g) * 0.5).clamp(-1.0, 1.0);
    }
    drain_front(&mut s.mic, FRAME);
    drain_front(&mut s.sys, FRAME);
    (s.frame_cb)(&mixed);
}

/// Emit one frame, zero-padding `lagging` (the short) side up to `FRAME`.
/// Drains `FRAME` from the overlong side and whatever it has (≤ FRAME) from the
/// lagging side. Caller guarantees the overlong side has ≥ FRAME samples and
/// the lagging side has < FRAME.
fn emit_padded(s: &mut MixerState, lagging: Side) {
    let mut mixed = [0f32; FRAME];
    let lagging_is_mic = matches!(lagging, Side::Mic);
    let (lagging_buf, overlong_buf) = if lagging_is_mic {
        (&mut s.mic, &mut s.sys)
    } else {
        (&mut s.sys, &mut s.mic)
    };
    let lagging_len = lagging_buf.len().min(FRAME);
    for i in 0..FRAME {
        let l = if i < lagging_len { lagging_buf[i] } else { 0.0 };
        let o = overlong_buf[i];
        mixed[i] = ((l + o) * 0.5).clamp(-1.0, 1.0);
    }
    drain_front(overlong_buf, FRAME);
    drain_front(lagging_buf, lagging_len);
    (s.frame_cb)(&mixed);
}

fn drain_front(buf: &mut VecDeque<f32>, n: usize) {
    if buf.len() >= n {
        buf.drain(..n);
    } else {
        buf.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex as StdMutex;

    fn frame_of(value: f32) -> [f32; FRAME] {
        [value; FRAME]
    }

    #[test]
    fn aligned_frames_sum_and_emit_once() {
        let emitted = Arc::new(StdMutex::new(Vec::<Vec<f32>>::new()));
        let emitted_cb = Arc::clone(&emitted);
        let mixer = AudioMixer::new(move |f: &[f32]| {
            emitted_cb.lock().unwrap().push(f.to_vec());
        });
        mixer.mic_sink()(frame_of(0.4).as_slice());
        assert!(
            emitted.lock().unwrap().is_empty(),
            "no emit before both sides fed"
        );
        mixer.sys_sink()(frame_of(0.2).as_slice());
        let out = emitted.lock().unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].len(), FRAME);
        assert!((out[0][0] - 0.3).abs() < 1e-6);
    }

    #[test]
    fn multiple_aligned_frames_drain_in_order() {
        let count = Arc::new(StdMutex::new(0u32));
        let count_cb = Arc::clone(&count);
        let mixer = AudioMixer::new(move |_f: &[f32]| {
            *count_cb.lock().unwrap() += 1;
        });
        // 3 frames worth on each side in one push.
        let mic: Vec<f32> = vec![0.1; FRAME * 3];
        let sys: Vec<f32> = vec![0.2; FRAME * 3];
        mixer.mic_sink()(&mic);
        mixer.sys_sink()(&sys);
        assert_eq!(*count.lock().unwrap(), 3);
    }

    #[test]
    fn stalled_source_triggers_padded_emit() {
        let count = Arc::new(StdMutex::new(0u32));
        let count_cb = Arc::clone(&count);
        let mixer = AudioMixer::new(move |_f: &[f32]| {
            *count_cb.lock().unwrap() += 1;
        });
        // Mic floods past MAX_LATENCY while sys stays empty.
        let flood: Vec<f32> = vec![0.5; MAX_LATENCY + FRAME];
        mixer.mic_sink()(&flood);
        let n = *count.lock().unwrap();
        assert!(n >= 1, "anti-growth guard must fire when one side stalls");
    }

    #[test]
    fn mix_buffers_aligns_to_shorter_and_sums() {
        let mic = vec![0.4f32; 10];
        let sys = vec![0.2f32; 6];
        let out = AudioMixer::mix_buffers(&mic, &sys);
        assert_eq!(out.len(), 6);
        assert!((out[0] - 0.3).abs() < 1e-6);
    }

    #[test]
    fn mix_buffers_clips_overshoot() {
        let mic = vec![1.0f32; 4];
        let sys = vec![1.0f32; 4];
        let out = AudioMixer::mix_buffers(&mic, &sys);
        // (1.0 + 1.0) * 0.5 == 1.0, within clamp.
        assert!((out[0] - 1.0).abs() < 1e-6);
    }
}
