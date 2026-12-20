"""Generate the triple-volume dataset (dataset "scale3") used for the volume test.

The supplied generator refuses a scale above 2.0. This runs a temporary copy of it, under /tmp, with only that limit
raised to 3.0; the supplied file is not changed. The same cohort gives the same data, which the pipeline checks against
work/evidence/raw_scale3_sha256.txt.

Run inside the spark container (about 10 minutes and 6 GB; the output folder must not exist yet):
    docker compose exec spark python /home/jovyan/work/experiments/make_triple_volume.py
"""

import os
import subprocess
import sys
from pathlib import Path

SUPPLIED = Path("/home/jovyan/tools/generate_history.py")  # mounted read-only
COPY = Path("/tmp/generate_history_scale3.py")
OUT = Path("/home/jovyan/data/scale3/history")
RAISED = (  # (supplied text, replacement)
    (b"if not (0.001 <= args.scale <= 2.0):", b"if not (0.001 <= args.scale <= 3.0):"),
    (b'ap.error("--scale must be between 0.001 and 2.0")', b'ap.error("--scale must be between 0.001 and 3.0")'),
)


def main():
    cohort = os.environ.get("COHORT", "").strip()
    if not cohort:
        sys.exit("COHORT is not set (see .env)")
    if OUT.exists():
        sys.exit(f"{OUT} already exists: nothing was generated")
    source = SUPPLIED.read_bytes()
    for old, new in RAISED:
        if source.count(old) != 1:
            sys.exit(f"the supplied generator has changed: expected exactly one {old!r}")
        source = source.replace(old, new)
    COPY.write_bytes(source)
    subprocess.run([sys.executable, str(COPY), "--cohort", cohort, "--out", str(OUT), "--scale", "3"], check=True)


if __name__ == "__main__":
    main()
