"""Copy the server's recordings to this computer, keeping every file.

The server deletes raw recordings after 48 hours (deploy/clean.sh), so this runs
nightly (Windows Task Scheduler, "nyc-live pull recordings") and fetches every
finished file it does not already have into data/server/, the same layout as
data/ on the server. Files are copied, never changed: a file already here with
the same size is skipped, a new one is written under a ".part" name, checked
(gzip files are read to the end) and then renamed.

The laptop's own recorders write to data/status etc.; the two recordings are
kept apart because they fetch at different moments and would double-count.

Usage: py -3 deploy/pull_recordings.py [--host ubuntu@52.86.172.3] [--dest data/server]
"""
import argparse
import datetime
import gzip
import os
import re
import subprocess
import sys
import tarfile
import threading

REMOTE_ROOT = "/srv/nyc-live/data"
FOLDERS = ["status", "subway/trips", "subway/alerts", "station_information"]
# Only finished recordings: the recorders write ".<name>.tmp" and rename.
NAME = re.compile(r"^(status|subway/trips|subway/alerts|station_information)/"
                  r"[a-z_]+-[0-9TZ-]+\.json(l\.gz)?$")
SSH = r"C:\Windows\System32\OpenSSH\ssh.exe" if os.name == "nt" else "ssh"
SSH_OPTS = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=20", "-o", "ServerAliveInterval=30"]


def remote_files(host):
    cmd = "cd %s && find %s -type f -printf '%%p %%s\\n'" % (REMOTE_ROOT, " ".join(FOLDERS))
    out = subprocess.run([SSH] + SSH_OPTS + [host, cmd], check=True,
                         stdout=subprocess.PIPE).stdout.decode()
    files = {}
    for line in out.splitlines():
        name, size = line.rsplit(" ", 1)
        if NAME.match(name):
            files[name] = int(size)
    return files


def check(path):
    if path.endswith(".gz"):
        with gzip.open(path, "rb") as f:
            while f.read(1 << 20):
                pass


def fetch(host, names, sizes, dest):
    """Stream the named files as one tar over ssh; return the number written."""
    proc = subprocess.Popen([SSH] + SSH_OPTS + [host, "cd %s && tar -cf - -T -" % REMOTE_ROOT],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def feed():  # a thread, so a long list can't deadlock against tar's output
        proc.stdin.write("".join(n + "\n" for n in names).encode())
        proc.stdin.close()
    threading.Thread(target=feed, daemon=True).start()

    wanted, written = set(names), 0
    with tarfile.open(fileobj=proc.stdout, mode="r|") as tar:
        for m in tar:
            if not m.isfile() or m.name not in wanted:
                continue
            path = os.path.join(dest, *m.name.split("/"))
            part = path + ".part"
            os.makedirs(os.path.dirname(path), exist_ok=True)
            src = tar.extractfile(m)
            with open(part, "wb") as f:
                while True:
                    chunk = src.read(1 << 20)
                    if not chunk:
                        break
                    f.write(chunk)
            if os.path.getsize(part) != sizes[m.name]:
                os.remove(part)
                raise RuntimeError("size mismatch: " + m.name)
            check(part)
            os.utime(part, (m.mtime, m.mtime))
            os.replace(part, path)
            written += 1
    if proc.wait() != 0:
        raise RuntimeError("remote tar exited %d" % proc.returncode)
    return written


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="ubuntu@52.86.172.3")
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    ap.add_argument("--dest", default=os.path.join(here, "data", "server"))
    a = ap.parse_args()

    started = datetime.datetime.now()
    files = remote_files(a.host)
    missing = sorted(n for n, s in files.items()
                     if not (os.path.isfile(os.path.join(a.dest, *n.split("/")))
                             and os.path.getsize(os.path.join(a.dest, *n.split("/"))) == s))
    written = 0
    for i in range(0, len(missing), 2000):
        written += fetch(a.host, missing[i:i + 2000], files, a.dest)
    line = "%s server files %d, fetched %d of %d missing, %.0f s\n" % (
        started.strftime("%Y-%m-%d %H:%M:%S"), len(files), written, len(missing),
        (datetime.datetime.now() - started).total_seconds())
    os.makedirs(a.dest, exist_ok=True)
    with open(os.path.join(a.dest, "pull.log"), "a") as f:
        f.write(line)
    sys.stdout.write(line)
    return 0 if written == len(missing) else 1


if __name__ == "__main__":
    sys.exit(main())
