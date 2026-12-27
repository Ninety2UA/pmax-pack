# README banner source

An 8 second loop of one night. Ninety thin lines, one per day and the newest the
brightest, run in from Google Ads and fill the check. Only then do the lines to
the tables run, and all fourteen tables light up in the same moment. They dim
again before the loop starts over.

- `index.html`: the HyperFrames composition (1600x640, 30 fps, one paused GSAP
  timeline). Everything in it is drawn in SVG and HTML.
- `render.sh`: checks the composition, renders the PNG frames and runs
  `encode.py`.
- `encode.py`: keeps every second frame, rounds the corners, and writes
  `readme-hero.webp` and `readme-hero-static.png` into `docs/diagrams/`. The
  README shows the still picture to readers who prefer reduced motion.

## Render it again

Needs Node (for `npx hyperframes@0.8.125`) and Python 3 with Pillow built with
WebP support.

```bash
bash docs/diagrams/hero-src/render.sh
```

The frames go to a temporary directory; set `WORK=<dir>` to keep them somewhere
else. The first render fetches the Hanken Grotesk font from Google Fonts and
caches it. On macOS, `export PRODUCER_BROWSER_GPU_MODE=hardware` makes the
capture faster.
