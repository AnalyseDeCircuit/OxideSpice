//! The distribution's PolicyKit helper grants access until its stdin closes.
use super::UsbDeviceIdentity;
use std::{io, path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{ChildStdin, Command},
};

pub(super) async fn authorize(device: UsbDeviceIdentity) -> io::Result<ChildStdin> {
    let path=std::env::var_os("OXIDE_SPICE_USB_ACL_HELPER").map(PathBuf::from)
        .filter(|p|p.is_absolute()).ok_or_else(||io::Error::new(io::ErrorKind::PermissionDenied,"set OXIDE_SPICE_USB_ACL_HELPER to the installed spice-gtk ACL helper to request access"))?;
    let mut child = Command::new(path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let mut lease = child.stdin.take().unwrap();
    let mut output = child.stdout.take().unwrap();
    // EOF revokes the ACL, including on cancellation. Let the helper clean up before reaping it.
    tokio::spawn(async move {
        let _ = child.wait().await;
    });
    lease
        .write_all(format!("{} {}\n", device.bus_number, device.device_address).as_bytes())
        .await?;
    let mut reply = [0; 8];
    tokio::time::timeout(Duration::from_secs(30), output.read_exact(&mut reply))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "USB authorization timed out"))??;
    if &reply != b"SUCCESS\n" {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "USB authorization denied",
        ));
    }
    Ok(lease)
}
