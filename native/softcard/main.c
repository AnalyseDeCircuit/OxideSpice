// SPDX-License-Identifier: Apache-2.0
// One NSS database per process: libcacard's emulator is process-global.
#include <libcacard.h>
#include <stdint.h>
#include <stdio.h>
#ifdef _WIN32
#include <fcntl.h>
#include <io.h>
#endif
static int packet (unsigned char *buf, size_t cap)
{
  unsigned char h[4];
  if (fread (h, 1, 4, stdin) != 4) return -1;
  uint32_t n = ((uint32_t)h[0] << 24) | ((uint32_t)h[1] << 16) | ((uint32_t)h[2] << 8) | h[3];
  if (!n || n > cap || fread (buf, 1, n, stdin) != n) return -1;
  return (int)n;
}
static int reply (const unsigned char *p, int n)
{
  unsigned char h[4] = {0, (unsigned char)((unsigned)n >> 16), (unsigned char)((unsigned)n >> 8), (unsigned char)n};
  return fwrite (h, 1, 4, stdout) == 4 && fwrite (p, 1, n, stdout) == (size_t)n && fflush (stdout) == 0;
}
int main (void)
{
#ifdef _WIN32
  _setmode (_fileno (stdin), _O_BINARY);
  _setmode (_fileno (stdout), _O_BINARY);
#endif
  unsigned char config[8193];
  int n = packet (config, sizeof (config) - 1);
  if (n < 1) return 1;
  config[n] = 0;
  VCardEmulOptions *opts = vcard_emul_options ((const char *)config);
  if (!opts || vcard_emul_init (opts) != VCARD_EMUL_OK) return 2;
  VReader *reader = vreader_get_reader_by_name ("OxideSpice");
  if (!reader) return 3;
  unsigned char atr[64];
  int atr_len = sizeof (atr);
  if (vreader_power_on (reader, atr, &atr_len) != VREADER_OK || atr_len <= 0 || atr_len > (int)sizeof (atr) || !reply (atr, atr_len)) return 4;
  unsigned char in[65544], out[65538];
  while ((n = packet (in, sizeof (in))) > 0)
  {
    int len = sizeof (out);
    if (vreader_xfr_bytes (reader, in, n, out, &len) != VREADER_OK || len <= 0 || len > (int)sizeof (out) || !reply (out, len)) return 5;
  }
  vreader_power_off (reader);
  vreader_free (reader);
  return 0;
}
