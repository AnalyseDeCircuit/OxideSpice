// SPDX-License-Identifier: Apache-2.0
#include "scanout.h"
#include <limits.h>

EGLImageKHR oxide_scanout_import (EGLDisplay display, uint32_t width, uint32_t height,
                                  uint32_t fourcc, uint64_t modifier, const struct oxide_scanout_plane *planes, unsigned count)
{
  if (!display || !width || !height || width > INT_MAX || height > INT_MAX || !planes ||
      count < 1 || count > 4 || !epoxy_has_egl_extension (display, "EGL_EXT_image_dma_buf_import")) return EGL_NO_IMAGE_KHR;
  const int mods = epoxy_has_egl_extension (display, "EGL_EXT_image_dma_buf_import_modifiers");
  // The DRM invalid modifier requests implicit layout; it must not be passed as explicit.
  const int explicit_mod = modifier != UINT64_C (0x00ffffffffffffff);
  if (!mods && (count == 4 || (explicit_mod && modifier != 0))) return EGL_NO_IMAGE_KHR;
  static const EGLint fd[] = {EGL_DMA_BUF_PLANE0_FD_EXT, EGL_DMA_BUF_PLANE1_FD_EXT, EGL_DMA_BUF_PLANE2_FD_EXT, EGL_DMA_BUF_PLANE3_FD_EXT};
  static const EGLint offset[] = {EGL_DMA_BUF_PLANE0_OFFSET_EXT, EGL_DMA_BUF_PLANE1_OFFSET_EXT, EGL_DMA_BUF_PLANE2_OFFSET_EXT, EGL_DMA_BUF_PLANE3_OFFSET_EXT};
  static const EGLint pitch[] = {EGL_DMA_BUF_PLANE0_PITCH_EXT, EGL_DMA_BUF_PLANE1_PITCH_EXT, EGL_DMA_BUF_PLANE2_PITCH_EXT, EGL_DMA_BUF_PLANE3_PITCH_EXT};
  static const EGLint lo[] = {EGL_DMA_BUF_PLANE0_MODIFIER_LO_EXT, EGL_DMA_BUF_PLANE1_MODIFIER_LO_EXT, EGL_DMA_BUF_PLANE2_MODIFIER_LO_EXT, EGL_DMA_BUF_PLANE3_MODIFIER_LO_EXT};
  static const EGLint hi[] = {EGL_DMA_BUF_PLANE0_MODIFIER_HI_EXT, EGL_DMA_BUF_PLANE1_MODIFIER_HI_EXT, EGL_DMA_BUF_PLANE2_MODIFIER_HI_EXT, EGL_DMA_BUF_PLANE3_MODIFIER_HI_EXT};
  EGLint attr[6 + 4 * 10 + 1] = {EGL_WIDTH, (EGLint)width, EGL_HEIGHT, (EGLint)height, EGL_LINUX_DRM_FOURCC_EXT, (EGLint)fourcc};
  unsigned n = 6;
  for (unsigned i = 0; i < count; i++)
  {
    if (planes[i].fd < 0 || !planes[i].stride || planes[i].stride > INT_MAX || planes[i].offset > INT_MAX) return EGL_NO_IMAGE_KHR;
    attr[n++] = fd[i];
    attr[n++] = planes[i].fd;
    attr[n++] = offset[i];
    attr[n++] = (EGLint)planes[i].offset;
    attr[n++] = pitch[i];
    attr[n++] = (EGLint)planes[i].stride;
    if (mods && explicit_mod)
    {
      attr[n++] = lo[i];
      attr[n++] = (EGLint)modifier;
      attr[n++] = hi[i];
      attr[n++] = (EGLint)(modifier >> 32);
    }
  }
  attr[n] = EGL_NONE;
  return eglCreateImageKHR (display, EGL_NO_CONTEXT, EGL_LINUX_DMA_BUF_EXT, NULL, attr);
}
