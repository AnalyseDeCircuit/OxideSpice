"""Exercise the packaged companion protocol against disposable NSS credentials."""
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile

def packet(data):
    return struct.pack(">I", len(data)) + data

def response(data):
    size, = struct.unpack(">I", data[:4])
    assert 0 < size <= len(data) - 4
    return data[4:4+size], data[4+size:]

with tempfile.TemporaryDirectory() as tmp:
    db = "sql:" + tmp
    noise = Path(tmp, "noise")
    noise.write_bytes(os.urandom(1024))
    subprocess.run(["certutil", "-N", "--empty-password", "-d", db], check=True)
    names = ["sign", "encrypt", "auth"]
    for serial, name in enumerate(names, 1):
        subprocess.run(["certutil", "-S", "-x", "-d", db, "-n", name, "-s", "CN=" + name,
                        "-t", "u,u,u", "-k", "rsa", "-g", "2048", "-m", str(serial),
                        "-Z", "SHA256", "-z", str(noise)], check=True, stdin=subprocess.DEVNULL)
    config = f'db="{db}" use_hw=no soft=(,OxideSpice,CAC,,{",".join(names)})'
    # Select the CAC card capabilities container by its registered application ID.
    select = bytes.fromhex("00 A4 04 00 07 A0 00 00 01 16 DB 00")
    data = subprocess.run([sys.argv[1]], input=packet(config.encode()) + packet(select),
                          capture_output=True, check=True, timeout=20).stdout
    atr, data = response(data)
    result, rest = response(data)
    assert atr[0] in (0x3B, 0x3F) and not rest
    assert result[-2:] == b"\x90\x00" or result[-2] == 0x61, result.hex()
