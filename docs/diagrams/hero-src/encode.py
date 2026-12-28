"""Encode the rendered PNG sequence into the README hero files.

Usage: python3 encode.py <frames_dir> <out_dir>
<frames_dir> holds the PNG sequence from `hyperframes render --format
png-sequence`. Every other frame is kept (15 a second). The corners are cut
round like the diagrams, so the banner sits on GitHub's light and dark pages.
Needs Pillow built with WebP support.
"""
import os
import sys

from PIL import Image, ImageDraw

FRAMES = 240          # 8 s at 30 fps
STEP = 2
STATIC_FRAME = 181    # t = 6 s: the check is full and all fourteen tables are lit
RADIUS = 26

work, out = sys.argv[1], sys.argv[2]


def frame(number: int, mask: Image.Image) -> Image.Image:
    image = Image.open(os.path.join(work, "frame_%06d.png" % number)).convert("RGBA")
    image.putalpha(mask)
    return image


size = Image.open(os.path.join(work, "frame_000001.png")).size
mask = Image.new("L", (size[0] * 4, size[1] * 4))
ImageDraw.Draw(mask).rounded_rectangle((0, 0, size[0] * 4 - 1, size[1] * 4 - 1), RADIUS * 4, fill=255)
mask = mask.resize(size, Image.Resampling.LANCZOS)

frames = [frame(number, mask) for number in range(1, FRAMES + 1, STEP)]
durations = [67 if i % 3 else 66 for i in range(len(frames))]  # sums to 8000 ms
webp = os.path.join(out, "readme-hero.webp")
frames[0].save(webp, save_all=True, append_images=frames[1:], duration=durations, loop=0,
               quality=80, method=6, minimize_size=True)
still = os.path.join(out, "readme-hero-static.png")
frame(STATIC_FRAME, mask).save(still, optimize=True)
print("%s  %.2f MB   %s  %.2f MB" % (webp, os.path.getsize(webp) / 1e6, still, os.path.getsize(still) / 1e6))
