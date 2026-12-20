"""Generate the triple-volume dataset (dataset "scale3") used for the volume test.

The supplied generator refuses a scale above 2.0. This runs a temporary copy of it, under /tmp, with only that limit
raised to 3.0; the supplied file is not changed. The same cohort gives the same data, which the pipeline checks against
work/evidence/raw_scale3_sha256.txt.

Run inside the spark container (about 10 minutes and 6 GB; the output folder must not exist yet):
    docker compose exec spark python /home/jovyan/work/experiments/make_triple_volume.py
"""

import argparse
import hashlib
import os
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))
from kk import config  # noqa: E402

SUPPLIED = Path("/home/jovyan/tools/generate_history.py")  # where docker-compose.yml mounts it, read-only
# SHA-256 of the supplied generator with LF line endings, so a Windows checkout gives the same value.
SUPPLIED_SHA256 = "81735eb1571abb76f4d62c8916263b7b7bd1b2c8970a77cb16caa49c4b99df65"
COPY = Path("/tmp/generate_history_scale3.py")
RAISED = (  # (supplied text, replacement)
    (b"if not (0.001 <= args.scale <= 2.0):", b"if not (0.001 <= args.scale <= 3.0):"),
    (b'ap.error("--scale must be between 0.001 and 2.0")', b'ap.error("--scale must be between 0.001 and 3.0")'),
)


def scaled_copy(supplied):
    """The supplied generator's bytes with only its scale limit raised; stops if the generator is not the expected one."""
    source = supplied.read_bytes()
    digest = hashlib.sha256(source.replace(b"\r\n", b"\n")).hexdigest()
    if digest != SUPPLIED_SHA256:
        sys.exit(f"{supplied} is not the generator this was written for (sha256 {digest[:16]})")
    for old, new in RAISED:
        if source.count(old) != 1:
            sys.exit(f"the supplied generator has changed: expected exactly one {old!r}")
        source = source.replace(old, new)
    return source


def main():
    parser = argparse.ArgumentParser(description="Generate the triple-volume dataset.")
    parser.add_argument("--generator", type=Path, default=SUPPLIED, help="the supplied generate_history.py")
    args = parser.parse_args()
    cohort = os.environ.get("COHORT", "").strip()
    if not cohort:
        sys.exit("COHORT is not set (see .env)")
    out = config.dataset_root("scale3")
    source = scaled_copy(args.generator)
    if out.exists():
        sys.exit(f"{out} already exists: nothing was generated")
    COPY.write_bytes(source)
    subprocess.run([sys.executable, str(COPY), "--cohort", cohort, "--out", str(out), "--scale", "3"], check=True)


if __name__ == "__main__":
    main()
