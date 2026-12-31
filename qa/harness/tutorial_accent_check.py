"""Accent check for tutorial voices (CHG-1130): which English accent does each clip sound like?

Runs SpeechBrain's CommonAccent ECAPA classifier (16 English accents, trained on Common Voice;
MIT licence, model ``Jzuluaga/accent-id-commonaccent_ecapa``) on each WAV and prints its top
three accents. Use it before any voice sample goes to a reviewer: the reviewer asked for Indian
voices, and descriptions alone produced American-sounding speech that this check flags.

Validated 2026-12-10 on 7 controls, all correct at top-1: edge-tts en-IN Neerja and Prabhat, and
a human Common Voice Indian clip -> indian; en-US Aria and Guy -> us; en-GB Sonia -> england;
en-AU Natasha -> australia. Scores are flat (top about 0.10), so read the ranking, not the
numbers, and let a human ear make the final call.

Usage (needs the GPU venv)::

    qa/.venv-tts/bin/python qa/harness/tutorial_accent_check.py clip1.wav clip2.wav ...

Requires ``speechbrain``, ``torch``, ``torchaudio`` and ``soundfile`` (installed in ``qa/.venv-tts``).
"""

from __future__ import annotations

import sys
import warnings
from pathlib import Path

warnings.filterwarnings("ignore")

import soundfile as sf  # noqa: E402
import torch  # noqa: E402
import torchaudio  # noqa: E402
from speechbrain.inference.classifiers import EncoderClassifier  # noqa: E402

MODEL = "Jzuluaga/accent-id-commonaccent_ecapa"
SAVEDIR = Path.home() / ".cache" / "irt-accent-id"


def main(paths: list[str]) -> int:
    """Print the top three accents for each clip; return 2 when no paths are given."""
    if not paths:
        print(__doc__)
        return 2
    device = "cuda" if torch.cuda.is_available() else "cpu"
    clf = EncoderClassifier.from_hparams(source=MODEL, savedir=str(SAVEDIR), run_opts={"device": device})
    labels = clf.hparams.label_encoder
    for f in paths:
        try:
            data, sr = sf.read(f, dtype="float32", always_2d=True)
        except (OSError, RuntimeError) as e:
            print(f"{f}: cannot read ({e})")
            continue
        wav = torchaudio.functional.resample(torch.from_numpy(data.mean(1)).unsqueeze(0), sr, 16000)
        out = clf.classify_batch(wav)
        p = out[0][0].exp() if out[0].max() <= 0 else out[0][0].softmax(-1)
        top = torch.topk(p, 3)
        names = [labels.decode_ndim(int(i)) for i in top.indices]
        print(f"{Path(f).name[:44]:44s} " + "  ".join(f"{n}:{v:.2f}" for n, v in zip(names, top.values.tolist())))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
