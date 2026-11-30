use super::*;
use gstreamer as gst;
use gstreamer_app::{AppSink, AppSrc};
use gstreamer_video::{VideoFrameRef, VideoInfo, prelude::*};

pub(super) struct Decoder {
    pipeline: gst::Pipeline,
    source: AppSrc,
    sink: AppSink,
    pub input_time: u32,
    pub output_time: u32,
}
impl Decoder {
    pub fn open(codec: SpiceVideoCodec, width: u32, height: u32) -> Option<Self> {
        gst::init().ok()?;
        let (mime, parser, choices): (&str, Option<&str>, &[&str]) = match codec {
            SpiceVideoCodec::H264 => (
                "video/x-h264",
                Some("h264parse"),
                &[
                    "vtdec_hw",
                    "vah264dec",
                    "d3d11h264dec",
                    "nvh264dec",
                    "v4l2slh264dec",
                ],
            ),
            SpiceVideoCodec::H265 => (
                "video/x-h265",
                Some("h265parse"),
                &[
                    "vtdec_hw",
                    "vah265dec",
                    "d3d11h265dec",
                    "nvh265dec",
                    "v4l2slh265dec",
                ],
            ),
            SpiceVideoCodec::Vp9 => (
                "video/x-vp9",
                Some("vp9parse"),
                &["vavp9dec", "d3d11vp9dec", "nvvp9dec", "v4l2slvp9dec"],
            ),
            SpiceVideoCodec::Vp8 => (
                "video/x-vp8",
                None,
                &["vavp8dec", "d3d11vp8dec", "nvvp8dec", "v4l2slvp8dec"],
            ),
            SpiceVideoCodec::Mjpeg => ("image/jpeg", None, &["vajpegdec", "nvjpegdec"]),
        };
        Self::pipeline(codec, width, height, mime, parser, choices)
    }
    fn pipeline(
        codec: SpiceVideoCodec,
        width: u32,
        height: u32,
        mime: &str,
        parser: Option<&str>,
        choices: &[&str],
    ) -> Option<Self> {
        let media = gst::Caps::builder(mime).build();
        for name in choices {
            let Some(factory) = gst::ElementFactory::find(name) else {
                continue;
            };
            if !factory.can_sink_any_caps(&media) {
                continue;
            }
            let Ok(decoder) = factory.create().build() else {
                continue;
            };
            let pipeline = gst::Pipeline::new();
            let mut caps = gst::Caps::builder(mime)
                .field("width", i32::try_from(width).ok()?)
                .field("height", i32::try_from(height).ok()?);
            if matches!(codec, SpiceVideoCodec::H264 | SpiceVideoCodec::H265) {
                caps = caps
                    .field("stream-format", "byte-stream")
                    .field("alignment", "au");
            }
            let source = AppSrc::builder()
                .caps(&caps.build())
                .format(gst::Format::Time)
                .is_live(true)
                .max_bytes(16 << 20)
                .build();
            let sink = AppSink::builder()
                .caps(
                    &gst::Caps::builder("video/x-raw")
                        .field("format", "RGBA")
                        .build(),
                )
                .sync(false)
                .max_buffers(2)
                .drop(true)
                .build();
            let convert = gst::ElementFactory::make("videoconvert").build().ok()?;
            let mut chain: Vec<&gst::Element> = vec![source.upcast_ref()];
            let pre = parser
                .map(|p| gst::ElementFactory::make(p).build())
                .transpose()
                .ok()?;
            if let Some(p) = &pre {
                chain.push(p);
            }
            chain.extend([&decoder, &convert, sink.upcast_ref()]);
            if pipeline.add_many(chain.iter().copied()).is_err()
                || gst::Element::link_many(chain).is_err()
            {
                continue;
            }
            let hw = Self {
                pipeline,
                source,
                sink,
                input_time: 0,
                output_time: 0,
            };
            if hw.pipeline.set_state(gst::State::Playing).is_ok() {
                return Some(hw);
            }
        }
        None
    }
    pub fn decode(
        &mut self,
        packet: &[u8],
        w: u32,
        h: u32,
        limits: DecodeLimits,
        cancel: impl Fn() -> bool,
    ) -> Result<Option<DecodedVideoFrame>, VideoDecodeError> {
        if packet.len() > 16 << 20 || self.source.current_level_bytes() > 16 << 20 {
            return Err(VideoDecodeError::ResourceLimit);
        }
        let mut buffer =
            gst::Buffer::with_size(packet.len()).map_err(|_| VideoDecodeError::ResourceLimit)?;
        {
            let buf_ref = buffer.make_mut();
            buf_ref.set_pts(gst::ClockTime::from_mseconds(self.input_time.into()));
            buf_ref
                .copy_from_slice(0, packet)
                .map_err(|_| VideoDecodeError::ResourceLimit)?;
        }
        self.source
            .push_buffer(buffer)
            .map_err(|e| VideoDecodeError::InvalidBitstream(e.to_string()))?;
        if cancel() {
            return Err(VideoDecodeError::Cancelled);
        }
        // A complete JPEG must yield a frame even when the stream goes idle.
        let jpeg = self
            .source
            .caps()
            .is_some_and(|c| c.structure(0).is_some_and(|s| s.name() == "image/jpeg"));
        let Some(mut sample) = self
            .sink
            .try_pull_sample(gst::ClockTime::from_mseconds(if jpeg { 1000 } else { 30 }))
        else {
            if let Some(message) = self
                .pipeline
                .bus()
                .and_then(|b| b.pop_filtered(&[gst::MessageType::Error]))
            {
                if let gst::MessageView::Error(e) = message.view() {
                    return Err(VideoDecodeError::InvalidBitstream(e.error().to_string()));
                }
            }
            if jpeg {
                return Err(VideoDecodeError::InvalidBitstream(
                    "decoder did not output a JPEG frame".into(),
                ));
            }
            return Ok(None);
        };
        // Drain any already-decoded frames waiting in the sink so presentation
        // stays aligned to the latest decoded picture.
        while let Some(newer) = self.sink.try_pull_sample(gst::ClockTime::ZERO) {
            sample = newer;
        }
        let info = sample
            .caps()
            .and_then(|c| VideoInfo::from_caps(c).ok())
            .ok_or(VideoDecodeError::UnsupportedPixelLayout)?;
        let buffer = sample
            .buffer()
            .ok_or(VideoDecodeError::UnsupportedPixelLayout)?;
        if info.width() != w || info.height() != h {
            return Err(VideoDecodeError::InvalidBitstream(
                "unexpected hardware-decoded dimensions".into(),
            ));
        }
        validate_frame_bound(w, h, limits)?;
        self.output_time = buffer
            .pts()
            .map(|p| p.mseconds() as u32)
            .unwrap_or(self.input_time);
        let frame = VideoFrameRef::from_buffer_ref_readable(buffer, &info)
            .map_err(|_| VideoDecodeError::UnsupportedPixelLayout)?;
        let stride = usize::try_from(frame.plane_stride()[0])
            .map_err(|_| VideoDecodeError::UnsupportedPixelLayout)?;
        let row = w as usize * 4;
        let plane = frame
            .plane_data(0)
            .map_err(|_| VideoDecodeError::UnsupportedPixelLayout)?;
        if stride < row
            || stride
                .checked_mul(h as usize - 1)
                .and_then(|n| n.checked_add(row))
                .is_none_or(|n| plane.len() < n)
        {
            return Err(VideoDecodeError::UnsupportedPixelLayout);
        }
        let total = row * h as usize;
        let rgba = if stride == row {
            plane[..total].to_vec()
        } else {
            let mut rgba = Vec::with_capacity(total);
            for y in 0..h as usize {
                rgba.extend_from_slice(&plane[y * stride..y * stride + row]);
            }
            rgba
        };
        Ok(Some(DecodedVideoFrame {
            width: w,
            height: h,
            rgba,
        }))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    #[cfg(feature = "video-h264")]
    #[ignore = "requires a hardware H.264 decoder and its GStreamer driver"]
    fn hardware_h264_presents_the_encoded_color_with_its_timestamp() {
        use openh264::{
            encoder::Encoder,
            formats::{RgbSliceU8, YUVBuffer},
        };
        let mut d =
            Decoder::open(SpiceVideoCodec::H264, 128, 128).expect("no H.264 hardware backend");
        let mut enc = Encoder::new().unwrap();
        let rgb = [255, 0, 0].repeat(128 * 128);
        let yuv = YUVBuffer::from_rgb_source(RgbSliceU8::new(&rgb, (128, 128)));
        for i in 0..20 {
            d.input_time = 400 + i * 40;
            let packet = enc.encode(&yuv).unwrap().to_vec();
            if let Some(f) = d
                .decode(&packet, 128, 128, DecodeLimits::DISPLAY, || false)
                .unwrap()
            {
                assert!(
                    f.rgba
                        .chunks_exact(4)
                        .all(|p| p[0] > 205 && p[1] < 35 && p[2] < 35 && p[3] == 255)
                );
                assert!((400..=d.input_time).contains(&d.output_time));
                return;
            }
        }
        panic!("hardware decoder returned no frames");
    }
    #[test]
    fn jpeg_pipeline_preserves_pixels_and_presentation_time() {
        gst::init().unwrap();
        let mut d = Decoder::pipeline(
            SpiceVideoCodec::Mjpeg,
            8,
            8,
            "image/jpeg",
            None,
            &["jpegdec"],
        )
        .expect("GStreamer jpegdec is required");
        let mut jpeg = vec![];
        jpeg_encoder::Encoder::new(&mut jpeg, 95)
            .encode(&[255, 0, 0].repeat(64), 8, 8, jpeg_encoder::ColorType::Rgb)
            .unwrap();
        d.input_time = 197;
        let f = d
            .decode(&jpeg, 8, 8, DecodeLimits::DISPLAY, || false)
            .unwrap()
            .unwrap();
        assert_eq!((f.width, f.height, d.output_time), (8, 8, 197));
        assert!(
            f.rgba
                .chunks_exact(4)
                .all(|p| p[0] > 240 && p[1] < 15 && p[2] < 15 && p[3] == 255)
        );
    }
}
impl Drop for Decoder {
    fn drop(&mut self) {
        let _ = self.pipeline.set_state(gst::State::Null);
    }
}
