//! Encoded sizes of outbound frames, measured without allocating them.
use crate::protocol::{AMQPClass, BasicProperties, basic::gen_properties, gen_class};
use amq_protocol::frame::{AMQPFrame, BackToTheBuffer, GenError, WriteContext, gen_frame};
use std::io;

/// Frame type, channel and payload length before the payload, and the end
/// marker after it.
const FRAME_OVERHEAD: u64 = 8;
/// A content header's class, weight and body size before its properties.
const HEADER_FIXED: u64 = 2 + 2 + 8;

/// A writer that keeps only positions, for measuring a serialization.
#[derive(Default)]
struct Counter {
    position: u64,
    end: u64,
}

impl io::Write for Counter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.position += data.len() as u64;
        self.end = self.end.max(self.position);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl BackToTheBuffer for Counter {
    fn reserve_write_use<
        Tmp,
        Gen: Fn(WriteContext<Self>) -> Result<(WriteContext<Self>, Tmp), GenError>,
        Before: Fn(WriteContext<Self>, Tmp) -> amq_protocol::frame::GenResult<Self>,
    >(
        mut s: WriteContext<Self>,
        reserved: usize,
        generator: &Gen,
        before: &Before,
    ) -> Result<WriteContext<Self>, GenError> {
        let start = s.write.position;
        s.write.position += reserved as u64;
        s.write.end = s.write.end.max(s.write.position);
        let (mut s, tmp) = generator(s)?;
        let end = s.write.position;
        s.write.position = start;
        let mut s = before(s, tmp)?;
        s.write.position = end;
        Ok(s)
    }
}

fn measure(
    serialize: impl Fn(WriteContext<Counter>) -> amq_protocol::frame::GenResult<Counter>,
) -> u64 {
    // Serializing into a counter has no failure of its own; a generator
    // error leaves nothing to send, so it measures as unsendable.
    serialize(Counter::default().into())
        .map(|context| context.write.end)
        .unwrap_or(u64::MAX)
}

/// The whole encoded size of a method frame carrying `method`.
pub(crate) fn method_frame_bytes(method: &AMQPClass) -> u64 {
    measure(gen_class(method)).saturating_add(FRAME_OVERHEAD)
}

/// The whole encoded size of a content header frame with `properties`.
pub(crate) fn header_frame_bytes(properties: &BasicProperties) -> u64 {
    measure(gen_properties(properties)).saturating_add(FRAME_OVERHEAD + HEADER_FIXED)
}

/// The whole encoded size of `frame`.
pub(crate) fn frame_bytes(frame: &AMQPFrame) -> u64 {
    measure(gen_frame(frame))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        protocol::{basic, queue},
        types::{AMQPValue, FieldTable, LongString},
    };
    use amq_protocol::frame::AMQPContentHeader;

    fn encoded(frame: &AMQPFrame) -> u64 {
        gen_frame(frame)(Vec::new().into())
            .unwrap()
            .into_inner()
            .0
            .len() as u64
    }

    #[test]
    fn measures_what_the_generator_writes() {
        let mut arguments = FieldTable::default();
        arguments.insert(
            "x-long".into(),
            AMQPValue::LongString(LongString::from(vec![b'x'; 5000])),
        );
        let method = AMQPClass::Queue(queue::AMQPMethod::Declare(queue::Declare {
            queue: "q".into(),
            arguments,
            ..Default::default()
        }));
        let frame = AMQPFrame::Method(3, method.clone());
        assert_eq!(method_frame_bytes(&method), encoded(&frame));
        assert_eq!(frame_bytes(&frame), encoded(&frame));

        let properties = BasicProperties::default()
            .with_content_type("text/plain".into())
            .with_message_id("id".into());
        let header = AMQPFrame::Header(
            3,
            AMQPContentHeader {
                class_id: 60,
                body_size: 9,
                properties: properties.clone(),
            },
        );
        assert_eq!(header_frame_bytes(&properties), encoded(&header));
        let publish = AMQPClass::Basic(basic::AMQPMethod::Publish(basic::Publish {
            exchange: "e".into(),
            routing_key: "k".into(),
            mandatory: true,
            immediate: false,
        }));
        assert_eq!(
            method_frame_bytes(&publish),
            encoded(&AMQPFrame::Method(1, publish.clone()))
        );
    }
}
