"""Generate music cues for the tutorial videos with ACE-Step 1.5 (CHG-1134).

ACE-Step 1.5 is MIT-licensed. Its model card says it was trained on licensed, royalty-free
and synthetic music, and that its output may be used commercially. It runs locally on the GPU.

The cues follow the music brief in ``docs/tutorials/README.md``:

* instrumental only, major key, 108-116 BPM, joyful and melodic but light;
* bright, plucked or mallet instruments (ukulele, marimba, acoustic guitar, piano, claps)
  that leave the 1-4 kHz speech band mostly clear;
* one main theme for the whole series (a few styles to choose from), plus a short sting for
  chapter changes and end cards.

Usage (run with ACE-Step's own environment)::

    ~/src/ACE-Step-1.5/.venv/bin/python qa/harness/tutorial_music.py --out <dir> [--cues all|theme_acoustic,...]

Writes ``<dir>/<cue>_<n>.wav`` plus ``<dir>/cues.json`` (prompt, BPM, key, seed per file).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

ACE_ROOT = Path(os.environ.get("ACE_STEP_ROOT", Path.home() / "src" / "ACE-Step-1.5"))

COMMON = ("instrumental, no vocals, joyful, optimistic, warm and friendly, simple catchy major-key melody, "
          "steady light groove, clean modern mix, background music for a friendly software tutorial video")

CLASSICAL = ("instrumental, no vocals, acoustic orchestral instruments only, no drums, warm intimate recording, "
             "major key, calm and optimistic, background music for a friendly software tutorial video")

CUES = {
    "theme_acoustic": dict(
        caption="bright acoustic pop with ukulele strums, plucked acoustic guitar, marimba melody, "
                "light hand claps, soft kick drum and warm bass, " + COMMON,
        bpm=112, keyscale="D Major", duration=120),
    "theme_india": dict(
        caption="joyful Indian folk-pop fusion with santoor melody, light tabla groove, plucked acoustic guitar, "
                "soft hand claps and warm bass, " + COMMON,
        bpm=108, keyscale="G Major", duration=120),
    "theme_piano": dict(
        caption="uplifting piano pop with bouncy pizzicato strings, glockenspiel accents, light claps, "
                "soft kick and warm bass, " + COMMON,
        bpm=116, keyscale="C Major", duration=120),
    # Round 2 (user feedback 2026-12-11): piano pop rejected; try classical and Spanish guitar.
    "theme_bach": dict(
        caption="cheerful and soothing baroque chamber music in the style of J.S. Bach, harpsichord and string "
                "quartet with a gentle flute melody, flowing counterpoint, light and graceful, " + CLASSICAL,
        bpm=100, keyscale="G Major", duration=120),
    "theme_classical": dict(
        caption="gentle cheerful classical-era piece in the style of Beethoven's lighter works, solo piano melody "
                "with soft string accompaniment, lyrical and serene, " + CLASSICAL,
        bpm=96, keyscale="F Major", duration=120),
    "theme_flamenco": dict(
        caption="cheerful flamenco-style Spanish guitar in a bright major-key rumba, nylon-string guitar melody "
                "and rasgueado strums, light palmas hand claps, soft cajon and warm upright bass, " + COMMON,
        bpm=110, keyscale="A Major", duration=120),
    "sting": dict(
        caption="short bright uplifting logo sting, quick marimba and ukulele flourish rising to a happy resolved "
                "major chord, light shimmer, instrumental, no vocals",
        bpm=112, keyscale="D Major", duration=10),
}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--cues", default="all")
    ap.add_argument("--takes", type=int, default=2)
    ap.add_argument("--dit", default="acestep-v15-xl-sft")
    ap.add_argument("--lm", default="acestep-5Hz-lm-1.7B",
                    help="planning LM; must exist under checkpoints/ (generation stops if it fails to load)")
    ap.add_argument("--steps", type=int, default=None,
                    help="diffusion steps; default 8 for turbo models, 50 for sft/base (model card)")
    ap.add_argument("--guidance", type=float, default=7.0, help="CFG scale (sft/base only)")
    ap.add_argument("--seeds", default=None, help="comma-separated seeds, one per take, to reproduce takes")
    ap.add_argument("--backend", default="pt", choices=["pt", "vllm"])
    a = ap.parse_args()

    sys.path.insert(0, str(ACE_ROOT))
    os.chdir(ACE_ROOT)  # the handlers resolve checkpoints relative to the project root
    from acestep.handler import AceStepHandler
    from acestep.inference import GenerationConfig, GenerationParams, generate_music
    from acestep.llm_inference import LLMHandler

    dit, llm = AceStepHandler(), LLMHandler()
    dit.initialize_service(project_root=str(ACE_ROOT), config_path=a.dit, device="cuda")
    msg, ok = llm.initialize(checkpoint_dir=str(ACE_ROOT / "checkpoints"), lm_model_path=a.lm,
                             backend=a.backend, device="cuda")
    if not ok:  # without the LM the song has no structure plan and long takes drift or garble
        print(f"planning LM {a.lm} failed to load: {msg}", file=sys.stderr)
        return 1
    steps = a.steps or (8 if "turbo" in a.dit else 50)

    a.out.mkdir(parents=True, exist_ok=True)
    names = list(CUES) if a.cues == "all" else a.cues.split(",")
    log = []
    for name in names:
        spec = CUES[name]
        params = GenerationParams(caption=spec["caption"], lyrics="[Instrumental]", instrumental=True,
                                  bpm=spec["bpm"], keyscale=spec["keyscale"], timesignature="4",
                                  duration=spec["duration"], inference_steps=steps,
                                  guidance_scale=a.guidance, shift=3.0 if "turbo" in a.dit else 1.0)
        seeds = [int(x) for x in a.seeds.split(",")] if a.seeds else None
        config = GenerationConfig(batch_size=a.takes, audio_format="wav",
                                  **({"use_random_seed": False, "seeds": seeds} if seeds else {}))
        res = generate_music(dit, llm, params, config, save_dir=str(a.out / "_raw"))
        if not res.success:
            print(f"{name}: FAILED {res.error}", flush=True)
            continue
        for k, audio in enumerate(res.audios, 1):
            dst = a.out / f"{name}_{k}.wav"
            Path(audio["path"]).replace(dst)
            log.append({"file": dst.name, "cue": name, "caption": spec["caption"], "bpm": spec["bpm"],
                        "key": spec["keyscale"], "seed": audio.get("params", {}).get("seed"),
                        "dit": a.dit, "lm": a.lm, "steps": steps, "guidance": a.guidance})
            print(f"{name}: {dst.name}", flush=True)
    (a.out / "cues.json").write_text(json.dumps(log, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
