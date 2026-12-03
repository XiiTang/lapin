use crate::parsing::ParsingContext;
use amq_protocol::frame::{BackToTheBuffer, GenError, GenResult, WriteContext};
use futures_io::{AsyncRead, AsyncWrite};
use std::{
    cmp,
    io::{self, IoSlice, IoSliceMut},
    pin::Pin,
    task::{Context, Poll},
};
use zeroize::Zeroize;

#[derive(Debug, PartialEq, Clone)]
pub(crate) struct Buffer {
    memory: Vec<u8>,
    capacity: usize,
    position: usize,
    end: usize,
    available_data: usize,
}

pub(crate) struct Checkpoint {
    end: usize,
    backwards: bool,
}

impl Buffer {
    pub(crate) fn with_capacity(capacity: usize) -> Buffer {
        Buffer {
            memory: vec![0; capacity],
            capacity,
            position: 0,
            end: 0,
            available_data: 0,
        }
    }

    pub(crate) fn reset(&mut self) {
        self.memory.as_mut_slice().zeroize();
        self.position = 0;
        self.end = 0;
        self.available_data = 0;
    }

    pub(crate) fn checkpoint(&self) -> Checkpoint {
        Checkpoint {
            end: self.end,
            backwards: true,
        }
    }

    pub(crate) fn rollback(&mut self, checkpoint: Checkpoint) {
        if checkpoint.end == self.end {
            return;
        }
        if checkpoint.backwards {
            if self.end > checkpoint.end {
                self.available_data -= self.end - checkpoint.end;
            } else {
                self.available_data -= self.end + (self.capacity - checkpoint.end);
            }
        } else if self.end > checkpoint.end {
            self.available_data += (self.capacity - self.end) + checkpoint.end;
        } else {
            self.available_data += checkpoint.end - self.end;
        }
        self.end = checkpoint.end;
    }

    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    /// Grows the buffer to exactly `new_size` bytes, keeping its data in
    /// order at the start of a new allocation: a wrapped tail is linearized,
    /// and the old allocation is erased before it is released.
    pub(crate) fn grow(&mut self, new_size: usize) -> bool {
        if self.capacity >= new_size {
            return false;
        }
        let mut memory = Vec::new();
        memory.reserve_exact(new_size);
        let data = self.available_data;
        if data > 0 {
            let first = data.min(self.capacity - self.position);
            memory.extend_from_slice(&self.memory[self.position..self.position + first]);
            memory.extend_from_slice(&self.memory[..data - first]);
        }
        memory.resize(new_size, 0);
        let mut old = std::mem::replace(&mut self.memory, memory);
        old.as_mut_slice().zeroize();
        self.capacity = new_size;
        self.position = 0;
        self.end = data % new_size;
        true
    }

    pub(crate) fn available_data(&self) -> usize {
        self.available_data
    }

    pub(crate) fn available_space(&self) -> usize {
        self.capacity - self.available_data
    }

    pub(crate) fn consume(&mut self, count: usize) -> usize {
        let cnt = cmp::min(count, self.available_data());
        let first = cnt.min(self.capacity - self.position);
        self.memory[self.position..self.position + first].zeroize();
        self.memory[..cnt - first].zeroize();
        self.position += cnt;
        self.position %= self.capacity;
        self.available_data -= cnt;
        cnt
    }

    pub(crate) fn fill(&mut self, count: usize) -> usize {
        let cnt = cmp::min(count, self.available_space());
        self.end += cnt;
        self.end %= self.capacity;
        self.available_data += cnt;
        cnt
    }

    pub(crate) fn poll_write_to<T: AsyncWrite + ?Sized>(
        &self,
        cx: &mut Context<'_>,
        writer: Pin<&mut T>,
    ) -> Poll<io::Result<usize>> {
        if self.available_data() == 0 {
            Poll::Ready(Ok(0))
        } else if self.end > self.position {
            writer.poll_write(cx, &self.memory[self.position..self.end])
        } else {
            writer.poll_write_vectored(
                cx,
                &[
                    IoSlice::new(&self.memory[self.position..]),
                    IoSlice::new(&self.memory[..self.end]),
                ],
            )
        }
    }

    pub(crate) fn poll_read_from<T: AsyncRead + ?Sized>(
        &mut self,
        cx: &mut Context<'_>,
        reader: Pin<&mut T>,
    ) -> Poll<io::Result<usize>> {
        if self.available_space() == 0 {
            Poll::Ready(Ok(0))
        } else if self.end >= self.position {
            let (start, end) = self.memory.split_at_mut(self.end);
            reader.poll_read_vectored(
                cx,
                &mut [
                    IoSliceMut::new(&mut *end),
                    IoSliceMut::new(&mut start[..self.position]),
                ][..],
            )
        } else {
            reader.poll_read(cx, &mut self.memory[self.end..self.position])
        }
    }

    pub(crate) fn offset(&self, buf: ParsingContext<'_>) -> usize {
        let dataptr = self.memory[self.position..].as_ptr() as usize;
        let bufptr = buf.as_ptr() as usize;

        if dataptr < bufptr {
            bufptr - dataptr
        } else {
            let start = &self.memory[..0];
            let startptr = start.as_ptr() as usize;
            bufptr + self.capacity - self.position - startptr
        }
    }

    pub(crate) fn parsing_context(&self) -> ParsingContext<'_> {
        if self.available_data() == 0 {
            self.memory[self.end..self.end].into()
        } else if self.end > self.position {
            self.memory[self.position..self.end].into()
        } else {
            [&self.memory[self.position..], &self.memory[..self.end]].into()
        }
    }
}

impl io::Write for &mut Buffer {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let amt = if self.available_space() == 0 {
            0
        } else if self.end >= self.position {
            let mut space = &mut self.memory[self.end..];
            let mut amt = space.write(data)?;
            if amt == self.capacity - self.end {
                let mut space = &mut self.memory[..self.position];
                amt += space.write(&data[amt..])?;
            }
            amt
        } else {
            let mut space = &mut self.memory[self.end..self.position];
            space.write(data)?
        };
        self.fill(amt);
        Ok(amt)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl BackToTheBuffer for &mut Buffer {
    fn reserve_write_use<
        Tmp,
        Gen: Fn(WriteContext<Self>) -> Result<(WriteContext<Self>, Tmp), GenError>,
        Before: Fn(WriteContext<Self>, Tmp) -> GenResult<Self>,
    >(
        s: WriteContext<Self>,
        reserved: usize,
        generator: &Gen,
        before: &Before,
    ) -> Result<WriteContext<Self>, GenError> {
        if s.write.available_space() < reserved {
            return Err(GenError::BufferTooSmall(
                reserved - s.write.available_space(),
            ));
        }
        let start = s.write.checkpoint();
        s.write.fill(reserved);
        generator(s).and_then(|(s, tmp)| {
            let mut end = s.write.checkpoint();
            end.backwards = false;
            s.write.rollback(start);
            #[allow(clippy::manual_inspect)]
            before(s, tmp).map(|s| {
                s.write.rollback(end);
                s
            })
        })
    }
}

impl Drop for Buffer {
    fn drop(&mut self) {
        self.memory.as_mut_slice().zeroize();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn contents(buffer: &Buffer) -> Vec<u8> {
        let mut bytes = Vec::new();
        let context = buffer.parsing_context();
        bytes.extend(context.iter().copied());
        bytes
    }

    #[test]
    fn growth_linearizes_a_wrapped_tail_of_any_length() {
        // A tail shorter than the growth panicked in the former copy.
        for tail in [1usize, 3, 6] {
            let mut buffer = Buffer::with_capacity(8);
            (&mut buffer).write_all(&[0, 1, 2, 3, 4, 5, 6, 7]).unwrap();
            buffer.consume(6);
            let wrapped: Vec<u8> = (10..10 + tail as u8).collect();
            (&mut buffer).write_all(&wrapped).unwrap();
            let mut expected = vec![6, 7];
            expected.extend(&wrapped);
            assert_eq!(contents(&buffer), expected);

            assert!(buffer.grow(13));
            assert_eq!(buffer.capacity(), 13);
            assert_eq!(buffer.memory.capacity(), 13);
            assert_eq!(contents(&buffer), expected);
            (&mut buffer).write_all(&[99]).unwrap();
            expected.push(99);
            assert_eq!(contents(&buffer), expected);
            assert_eq!(buffer.consume(expected.len()), expected.len());
            assert_eq!(buffer.available_data(), 0);
        }
    }

    #[test]
    fn growth_of_a_full_buffer_keeps_every_byte() {
        let mut buffer = Buffer::with_capacity(4);
        (&mut buffer).write_all(&[1, 2, 3, 4]).unwrap();
        buffer.consume(2);
        (&mut buffer).write_all(&[5, 6]).unwrap();
        assert_eq!(buffer.available_space(), 0);
        assert!(buffer.grow(6));
        assert_eq!(contents(&buffer), vec![3, 4, 5, 6]);
        assert_eq!(buffer.available_space(), 2);
        assert!(!buffer.grow(6));
    }
}
