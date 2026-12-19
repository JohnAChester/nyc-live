"""Join two recordings of the same feed at a cut time, without taking any snapshot from both.

John Chester | CISC 5950 Big Data Computing | After the holdout | 12/18/2026

Files from <first dir> before the cut and from <second dir> at or after it are hard-linked
(copied if linking fails) into <out dir>. Times are the UTC stamps in the file names.

Usage (from final-project/):
  python experiments/merge_recordings.py 20261208T050000 data/subway/trips data/server/subway/trips trips- out/x
"""
import os
import shutil
import sys


def main(cut, first, second, prefix, out_dir):
    k = len(prefix)
    if os.path.exists(out_dir):
        shutil.rmtree(out_dir)
    os.makedirs(out_dir)
    n = [0, 0]
    for i, (src, keep) in enumerate(((first, lambda t: t < cut), (second, lambda t: t >= cut))):
        for name in sorted(os.listdir(src)):
            if name.startswith(prefix) and keep(name[k:k + 15]):
                a, b = os.path.join(src, name), os.path.join(out_dir, name)
                try:
                    os.link(a, b)
                except OSError:
                    shutil.copy2(a, b)
                n[i] += 1
    print("%d files from %s before %sZ, %d from %s after -> %s" % (n[0], first, cut, n[1], second, out_dir))


if __name__ == "__main__":
    if len(sys.argv) != 6:
        sys.exit(__doc__)
    main(*sys.argv[1:])
