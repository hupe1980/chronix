#!/usr/bin/env python3
"""Measure a fresh Chronix store on the filesystem selected by --work-dir."""
import argparse
import ctypes
import datetime
import hashlib
import json
import os
import platform
import plistlib
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def writes(pid):
    if sys.platform.startswith("linux"):
        values = dict(line.split(": ") for line in Path(f"/proc/{pid}/io").read_text().splitlines())
        return {key: int(values[key]) for key in ("write_bytes", "cancelled_write_bytes", "wchar")}
    if sys.platform == "darwin":
        # XNU sys/resource.h, rusage_info_v2: UUID followed by eighteen u64s.
        class Usage(ctypes.Structure):
            _fields_ = [("uuid", ctypes.c_ubyte * 16), ("counters", ctypes.c_uint64 * 18)]

        usage = Usage()
        libproc = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
        if libproc.proc_pid_rusage(pid, 2, ctypes.byref(usage)):
            raise OSError(ctypes.get_errno(), "proc_pid_rusage")
        return {"ri_diskio_byteswritten": usage.counters[17]}
    raise RuntimeError("OS write counters are implemented for Linux and macOS")


def machine(root):
    if sys.platform == "darwin":
        device = subprocess.check_output(["df", "-P", root], text=True).splitlines()[-1].split()[0]
        disk = plistlib.loads(subprocess.check_output(["diskutil", "info", "-plist", device]))
        return {"cpu": subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip(),
                "ram_bytes": int(subprocess.check_output(["sysctl", "-n", "hw.memsize"])),
                "device": device, "filesystem": disk["FilesystemType"], "mount": disk["MountPoint"],
                "solid_state": disk.get("SolidState"), "write_source": "proc_pid_rusage RUSAGE_INFO_V2"}
    cpuinfo = Path("/proc/cpuinfo").read_text().splitlines()
    cpu = next((line.split(":", 1)[1].strip() for line in cpuinfo
                if line.startswith(("model name", "Hardware", "Model"))), platform.machine())
    mount = json.loads(subprocess.check_output(
        ["findmnt", "--json", "--target", root, "--output", "SOURCE,FSTYPE,TARGET"]))["filesystems"][0]
    return {"cpu": cpu, "ram_bytes": os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE"),
            "device": mount["source"], "filesystem": mount["fstype"], "mount": mount["target"],
            "write_source": "/proc/PID/io"}


def worker(binary, directory, days, shard_hours, phase, cut="", pace=False):
    start = time.monotonic()
    with subprocess.Popen([binary, phase, directory, str(days), cut, str(shard_hours),
                           "paced" if pace else "accelerated"], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as proc:
        try:
            line = proc.stdout.readline()
            if not line:
                raise RuntimeError(f"{phase} returned no report (exit {proc.wait()})")
            result = json.loads(line)
            result["process_writes"] = writes(proc.pid)
            if phase == "cut":
                proc.kill()
            else:
                proc.stdin.close()  # release the worker after sampling counters
            _, status, usage = os.wait4(proc.pid, 0)
            proc.returncode = os.waitstatus_to_exitcode(status)
            expected = -signal.SIGKILL if phase == "cut" else 0
            if proc.returncode != expected:
                raise RuntimeError(f"{phase}: worker exit {proc.returncode}, expected {expected}")
            result["peak_rss_bytes"] = int(usage.ru_maxrss) * (1 if sys.platform == "darwin" else 1024)
            result["elapsed_s"] = round(time.monotonic() - start, 3)
            return result
        finally:
            if proc.returncode is None:
                proc.kill()


def retained_bytes(root):
    apparent = {}
    allocated = 0
    for path in root.rglob("*"):
        st = path.stat()
        allocated += st.st_blocks * 512
        if path.is_file():
            area = path.relative_to(root).parts[0]
            apparent[area] = apparent.get(area, 0) + st.st_size
    return {"file_bytes": apparent, "allocated_bytes": allocated}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/release/examples/edge_budget"))
    parser.add_argument("--work-dir", type=Path, help="existing mount on which to create a temporary database")
    parser.add_argument("--history-days", type=int, default=1095, choices=range(3, 1096), metavar="3..1095")
    parser.add_argument("--shard-hours", type=int, default=1, choices=(1, 2, 4, 24))
    parser.add_argument("--pace-day", action="store_true", help="ingest the measured day at one batch per wall-clock second")
    parser.add_argument("--cuts-only", action="store_true", help="exercise the cut points on an empty store")
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    with tempfile.TemporaryDirectory(dir=args.work_dir, prefix="chronix-edge-") as directory:
        root = Path(directory)
        with binary.open("rb") as stream:
            binary_sha256 = hashlib.sha256(stream.read()).hexdigest()
        report = {"os": platform.platform(), "arch": platform.machine(), "worker_sha256": binary_sha256,
                  "history_days": args.history_days, "series": 50, "cuts_only": args.cuts_only,
                  "day_pacing": "wall_clock" if args.pace_day else "accelerated",
                  "time_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                  "shard_hours": args.shard_hours, "periodic_wal_ms": 5000,
                  "device_wear_measured": False, "physical_power_cut": False, **machine(root)}
        print(json.dumps(report), flush=True)
        if not args.cuts_only:
            for phase in ("seed", "day", "verify"):
                row = worker(binary, root, args.history_days, args.shard_hours, phase, pace=args.pace_day)
                if phase == "day":
                    row["retained"] = retained_bytes(root)
                print(json.dumps(row), flush=True)
        for cut in ("periodic_ack", "per_batch_ack", "flush", "compaction"):
            ack = worker(binary, root, args.history_days, args.shard_hours, "cut", cut)["acknowledged"]
            row = worker(binary, root, args.history_days, args.shard_hours, "recover", cut)
            loss = ack - row["rows"]
            if loss < 0 or loss % 50 or (cut != "periodic_ack" and loss):
                raise RuntimeError(f"{cut}: acknowledged {ack}, recovered {row['rows']}")
            print(json.dumps(dict(row, cut=cut, acknowledged=ack, lost=loss)), flush=True)


if __name__ == "__main__":
    main()
