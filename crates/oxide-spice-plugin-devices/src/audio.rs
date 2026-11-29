use crate::{DeviceError, Result};
use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::{FromSample, Sample, SampleFormat, SizedSample, Stream};
use std::collections::VecDeque;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Format {
    pub channels: usize,
    pub rate: u32,
}

impl Format {
    pub fn new(channels: u32, rate: u32) -> Result<Self> {
        if !(1..=8).contains(&channels) || !(8000..=192000).contains(&rate) {
            return Err(DeviceError::Format);
        }
        Ok(Self {
            channels: channels as usize,
            rate,
        })
    }
}

// Queue whole input frames. A fractional input-frame cursor bridges independent clocks/rates.
pub(crate) struct Pipe {
    input: Format,
    output: Format,
    samples: VecDeque<f32>,
    phase: u64,
    max: usize,
    gain: Vec<u16>,
    muted: bool,
}
impl Pipe {
    fn new(input: Format, output: Format) -> Self {
        let max = input.rate as usize / 4 * input.channels;
        Self {
            input,
            output,
            samples: VecDeque::with_capacity(max),
            phase: 0,
            max,
            gain: Vec::new(),
            muted: false,
        }
    }
    fn push(&mut self, frame: &[f32]) {
        if self.samples.len() + frame.len() > self.max {
            self.samples.drain(..self.input.channels);
            self.phase = 0;
        }
        self.samples.extend(frame);
    }
    fn channel(&self, frame: usize, ch: usize) -> f32 {
        let base = frame * self.input.channels;
        if self.output.channels == 1 && self.input.channels > 1 {
            (0..self.input.channels)
                .map(|i| self.samples[base + i])
                .sum::<f32>()
                / self.input.channels as f32
        } else {
            self.samples[base + ch.min(self.input.channels - 1)]
        }
    }
    fn read(&mut self, out: &mut [f32]) -> bool {
        let next = self.phase + u64::from(self.input.rate);
        let consume = (next / u64::from(self.output.rate)) as usize;
        if self.samples.len() / self.input.channels < consume.max(2) {
            return false;
        }
        let frac = self.phase as f32 / self.output.rate as f32;
        for (ch, sample) in out.iter_mut().enumerate() {
            let a = self.channel(0, ch);
            let gain = if self.muted {
                0.
            } else {
                self.gain
                    .get(ch)
                    .or_else(|| self.gain.first())
                    .copied()
                    .unwrap_or(u16::MAX) as f32
                    / u16::MAX as f32
            };
            *sample = (a + (self.channel(1, ch) - a) * frac) * gain;
        }
        self.phase = next % u64::from(self.output.rate);
        self.samples.drain(..consume * self.input.channels);
        true
    }
}

pub(crate) struct LocalStream {
    stream: Stream,
    pipe: Arc<Mutex<Pipe>>,
    failed: Arc<AtomicBool>,
    pub format: Format,
    pub generation: (u64, u64),
}

impl LocalStream {
    pub fn open(input: bool, format: Format, generation: (u64, u64)) -> Result<Self> {
        let host = cpal::default_host();
        let device = if input {
            host.default_input_device()
        } else {
            host.default_output_device()
        }
        .ok_or(DeviceError::NoDevice)?;
        let native = if input {
            device.default_input_config()
        } else {
            device.default_output_config()
        }
        .map_err(|e| DeviceError::Audio(e.to_string()))?;
        let device_format = Format::new(native.channels().into(), native.sample_rate().0)?;
        let (src, dst) = if input {
            (device_format, format)
        } else {
            (format, device_format)
        };
        let pipe = Arc::new(Mutex::new(Pipe::new(src, dst)));
        let failed = Arc::new(AtomicBool::new(false));
        let config = native.config();
        macro_rules! open {
            ($t:ty) => {
                if input {
                    capture::<$t>(&device, &config, pipe.clone(), failed.clone())
                } else {
                    play::<$t>(&device, &config, pipe.clone(), failed.clone())
                }
            };
        }
        let stream = match native.sample_format() {
            SampleFormat::I16 => open!(i16),
            SampleFormat::U16 => open!(u16),
            SampleFormat::I32 => open!(i32),
            SampleFormat::F32 => open!(f32),
            SampleFormat::F64 => open!(f64),
            _ => return Err(DeviceError::Format),
        }
        .map_err(|e| DeviceError::Audio(e.to_string()))?;
        Ok(Self {
            stream,
            pipe,
            failed,
            format,
            generation,
        })
    }
    pub fn start(&self) -> Result<()> {
        self.stream
            .play()
            .map_err(|e| DeviceError::Audio(e.to_string()))
    }
    fn check(&self) -> Result<()> {
        if self.failed.load(Ordering::Relaxed) {
            Err(DeviceError::Audio("local audio stream stopped".into()))
        } else {
            Ok(())
        }
    }
    pub fn settings(&self, volumes: &[u16], muted: bool) {
        let mut p = self.pipe.lock().unwrap();
        p.gain = volumes.iter().copied().take(8).collect();
        p.muted = muted;
    }
    pub fn playback(&self, bytes: &[u8], discontinuity: bool) -> Result<()> {
        self.check()?;
        let n = self.format.channels;
        if !bytes.len().is_multiple_of(n * 2) {
            return Err(DeviceError::Format);
        }
        let mut p = self.pipe.lock().unwrap();
        if discontinuity {
            p.samples.clear();
            p.phase = 0;
        }
        let mut frame = [0f32; 8];
        for samples in bytes.chunks_exact(n * 2) {
            for (out, s) in frame.iter_mut().zip(samples.chunks_exact(2)) {
                *out = f32::from_sample(i16::from_le_bytes([s[0], s[1]]));
            }
            p.push(&frame[..n]);
        }
        Ok(())
    }
    pub fn recorded(&self) -> Result<Vec<u8>> {
        self.check()?;
        let mut p = self.pipe.lock().unwrap();
        let mut bytes = Vec::new();
        let mut frame = [0f32; 8];
        let frame = &mut frame[..self.format.channels];
        while bytes.len() + frame.len() * 2 <= oxide_spice_protocol::MAX_RECORD_PACKET_BYTES
            && p.read(frame)
        {
            for &v in frame.iter() {
                bytes.extend_from_slice(&i16::from_sample(v).to_le_bytes());
            }
        }
        Ok(bytes)
    }
}
fn capture<T: SizedSample>(
    dev: &cpal::Device,
    cfg: &cpal::StreamConfig,
    pipe: Arc<Mutex<Pipe>>,
    err: Arc<AtomicBool>,
) -> std::result::Result<Stream, cpal::BuildStreamError>
where
    f32: FromSample<T>,
{
    let channels = usize::from(cfg.channels);
    dev.build_input_stream(
        cfg,
        move |data: &[T], _| {
            if let Ok(mut p) = pipe.try_lock() {
                let mut buf = [0.; 8];
                for frame in data.chunks_exact(channels) {
                    for (i, s) in frame.iter().enumerate() {
                        buf[i] = s.to_sample();
                    }
                    p.push(&buf[..channels]);
                }
            }
        },
        move |_| err.store(true, Ordering::Relaxed),
        None,
    )
}
fn play<T: SizedSample + FromSample<f32>>(
    dev: &cpal::Device,
    cfg: &cpal::StreamConfig,
    pipe: Arc<Mutex<Pipe>>,
    err: Arc<AtomicBool>,
) -> std::result::Result<Stream, cpal::BuildStreamError> {
    let channels = usize::from(cfg.channels);
    dev.build_output_stream(
        cfg,
        move |data: &mut [T], _| {
            data.fill(T::EQUILIBRIUM);
            if let Ok(mut p) = pipe.try_lock() {
                let mut buf = [0.; 8];
                for frame in data.chunks_exact_mut(channels) {
                    if !p.read(&mut buf[..channels]) {
                        break;
                    }
                    for (i, s) in frame.iter_mut().enumerate() {
                        *s = T::from_sample(buf[i]);
                    }
                }
            }
        },
        move |_| err.store(true, Ordering::Relaxed),
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stereo_input_is_mixed_resampled_and_muted_in_whole_frames() {
        let mut pipe = Pipe::new(
            Format::new(2, 48000).unwrap(),
            Format::new(1, 24000).unwrap(),
        );
        for frame in [[1., 0.], [1., 1.], [0., 0.], [1., 1.]] {
            pipe.push(&frame);
        }
        let mut out = [0.];
        assert!(pipe.read(&mut out));
        assert_eq!(out, [0.5]);
        pipe.muted = true;
        assert!(pipe.read(&mut out));
        assert_eq!(out, [0.]);
        assert!(!pipe.read(&mut out));
    }
}
