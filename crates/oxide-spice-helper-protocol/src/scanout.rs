//! Private datagram channel: one complete layout and its owned DMA-BUFs per draw.
use crate::HelperRect;
use rustix::net::{
    RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
};
use serde::{Deserialize, Serialize};
use std::{
    io::{self, IoSlice, IoSliceMut},
    mem::MaybeUninit,
    os::{
        fd::{BorrowedFd, OwnedFd},
        unix::net::UnixDatagram,
    },
    path::{Path, PathBuf},
};
#[derive(Serialize, Deserialize, Debug)]
pub struct Plane {
    pub offset: u32,
    pub stride: u32,
}
#[derive(Serialize, Deserialize, Debug)]
pub struct Draw {
    pub frame_id: u64,
    pub connection_generation: u64,
    pub channel: u8,
    pub width: u32,
    pub height: u32,
    pub fourcc: u32,
    pub modifier: u64,
    pub top_down: bool,
    pub dirty: HelperRect,
    pub planes: Vec<Plane>,
}
impl Draw {
    fn valid(&self, count: usize) -> bool {
        (1..=4).contains(&count)
            && self.planes.len() == count
            && self.width > 0
            && self.height > 0
            && self.planes.iter().all(|p| p.stride != 0)
            && self
                .dirty
                .x
                .checked_add(self.dirty.width)
                .is_some_and(|x| x <= self.width)
            && self
                .dirty
                .y
                .checked_add(self.dirty.height)
                .is_some_and(|y| y <= self.height)
    }
}
pub struct Sender(UnixDatagram);
impl Sender {
    pub fn connect(path: &Path) -> io::Result<Self> {
        let s = UnixDatagram::unbound()?;
        s.connect(path)?;
        s.set_nonblocking(true)?;
        Ok(Self(s))
    }
    pub fn send(&self, draw: &Draw, fds: &[BorrowedFd<'_>]) -> io::Result<()> {
        if !draw.valid(fds.len()) {
            return Err(io::Error::other("invalid scanout layout"));
        }
        let data = serde_json::to_vec(draw)?;
        let mut storage = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(4))];
        let mut ancillary = SendAncillaryBuffer::new(&mut storage);
        if !ancillary.push(SendAncillaryMessage::ScmRights(fds)) {
            return Err(io::Error::other("too many DMA-BUF planes"));
        }
        let n = sendmsg(
            &self.0,
            &[IoSlice::new(&data)],
            &mut ancillary,
            SendFlags::empty(),
        )?;
        if n != data.len() {
            return Err(io::Error::other("short scanout datagram"));
        }
        Ok(())
    }
}
pub struct Receiver {
    socket: UnixDatagram,
    _dir: tempfile::TempDir,
    path: PathBuf,
}
impl Receiver {
    pub fn bind() -> io::Result<Self> {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::Builder::new()
            .prefix("oxgl")
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()?;
        let path = dir.path().join("fd");
        let socket = UnixDatagram::bind(&path)?;
        Ok(Self {
            socket,
            _dir: dir,
            path,
        })
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn socket(&self) -> &UnixDatagram {
        &self.socket
    }
    pub fn recv(&self) -> io::Result<(Draw, Vec<OwnedFd>)> {
        let mut storage = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(4))];
        let mut ancillary = RecvAncillaryBuffer::new(&mut storage);
        let mut data = [0; 2048];
        #[cfg(target_os = "linux")]
        let flags = RecvFlags::CMSG_CLOEXEC;
        #[cfg(not(target_os = "linux"))]
        let flags = RecvFlags::empty();
        let msg = recvmsg(
            &self.socket,
            &mut [IoSliceMut::new(&mut data)],
            &mut ancillary,
            flags,
        )?;
        let mut fds = vec![];
        for c in ancillary.drain() {
            if let RecvAncillaryMessage::ScmRights(items) = c {
                for fd in items {
                    #[cfg(not(target_os = "linux"))]
                    rustix::io::fcntl_setfd(&fd, rustix::io::FdFlags::CLOEXEC)?;
                    fds.push(fd);
                }
            }
        }
        if msg
            .flags
            .intersects(ReturnFlags::TRUNC | ReturnFlags::CTRUNC)
        {
            return Err(io::Error::other("truncated scanout datagram"));
        }
        let draw: Draw = serde_json::from_slice(&data[..msg.bytes])?;
        if !draw.valid(fds.len()) {
            return Err(io::Error::other("invalid scanout layout"));
        }
        Ok((draw, fds))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Seek, Write};
    use std::os::fd::AsFd;
    #[test]
    fn transfers_owned_plane_with_its_layout() {
        let rx = Receiver::bind().unwrap();
        let tx = Sender::connect(rx.path()).unwrap();
        let mut f = tempfile::tempfile().unwrap();
        f.write_all(b"plane").unwrap();
        f.rewind().unwrap();
        tx.send(
            &Draw {
                frame_id: 7,
                connection_generation: 1,
                channel: 2,
                width: 1,
                height: 1,
                fourcc: 1,
                modifier: 0,
                top_down: true,
                dirty: HelperRect {
                    x: 0,
                    y: 0,
                    width: 1,
                    height: 1,
                },
                planes: vec![Plane {
                    stride: 4,
                    offset: 0,
                }],
            },
            &[f.as_fd()],
        )
        .unwrap();
        drop(f);
        let (d, mut fd) = rx.recv().unwrap();
        assert_eq!((d.frame_id, d.channel, d.planes[0].stride), (7, 2, 4));
        let mut bytes = vec![];
        std::fs::File::from(fd.pop().unwrap())
            .read_to_end(&mut bytes)
            .unwrap();
        assert_eq!(bytes, b"plane");
    }
}
