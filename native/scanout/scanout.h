// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <epoxy/egl.h>
#include <stdint.h>

struct oxide_scanout_plane
{
  int fd;
  uint32_t offset, stride;
};
// Imports borrowed plane FDs on the viewer's own EGL display. The caller owns the image.
EGLImageKHR oxide_scanout_import (EGLDisplay display, uint32_t width, uint32_t height,
                                  uint32_t fourcc, uint64_t modifier, const struct oxide_scanout_plane *planes, unsigned count);
