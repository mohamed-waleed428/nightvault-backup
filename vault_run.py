#!/usr/bin/env python3
"""NightVault: incremental folder backups with verify, restore and pruning.

Standard library only. Run `python vault_run.py --help` for the commands.
"""

import argparse
import fnmatch
import hashlib
import json
import logging
import os
import re
import shutil
import sys
from datetime import datetime
from pathlib import Path

MANIFEST = "manifest.json"
log = logging.getLogger("nightvault")


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 256), b""):
            h.update(chunk)
    return h.hexdigest()


def human_size(n):
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024


def load_config(path):
    cfg = {"sources": [], "destination": "", "keep_last": 5, "exclude": []}
    if path:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        cfg.update({k: v for k, v in data.items() if k in cfg})
    return cfg


def setup_logging(dest, dry_run):
    log.setLevel(logging.INFO)
    for handler in log.handlers:
        handler.close()
    log.handlers.clear()
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s", "%Y-%m-%d %H:%M:%S")
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(logging.Formatter("%(message)s"))
    log.addHandler(console)
    if dest and not dry_run:
        log_dir = Path(dest) / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        fh = logging.FileHandler(log_dir / "nightvault.log", encoding="utf-8")
        fh.setFormatter(fmt)
        log.addHandler(fh)


def snapshots(dest):
    dest = Path(dest)
    if not dest.is_dir():
        return []
    found = [p for p in dest.iterdir() if p.is_dir() and (p / MANIFEST).is_file()]
    return sorted(found, key=lambda p: ((p / MANIFEST).stat().st_mtime_ns, p.name))


def read_manifest(snap):
    return json.loads((Path(snap) / MANIFEST).read_text(encoding="utf-8"))


def excluded(rel, name, patterns):
    return any(fnmatch.fnmatch(name, p) or fnmatch.fnmatch(rel, p) for p in patterns)


def scan_sources(sources, dest, patterns):
    """Return (entries, skipped). Entry: dict with source name, rel path, full path."""
    entries, skipped = [], []
    dest_resolved = Path(dest).resolve() if dest else None
    used_names = {}
    for src in sources:
        src = Path(src).expanduser()
        if not src.is_dir():
            raise SystemExit(f"Source folder not found: {src}")
        name = src.resolve().name or "root"
        if name in used_names:
            used_names[name] += 1
            name = f"{name}-{used_names[name]}"
        else:
            used_names[name] = 1
        for root, dirs, files in os.walk(src):
            root_p = Path(root)
            # Never back up the destination into itself.
            dirs[:] = [d for d in dirs
                       if dest_resolved is None
                       or (root_p / d).resolve() != dest_resolved]
            for fname in sorted(files):
                full = root_p / fname
                rel = full.relative_to(src).as_posix()
                if full.is_symlink():
                    skipped.append(f"{name}/{rel} (symlink)")
                    continue
                if excluded(rel, fname, patterns):
                    skipped.append(f"{name}/{rel} (excluded)")
                    continue
                entries.append({"source": name, "rel": rel, "path": full})
    return entries, skipped


class Lock:
    """Simple lock file so two scheduled runs cannot overlap."""

    def __init__(self, dest):
        self.path = Path(dest) / ".nightvault.lock"

    def __enter__(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.exists():
            raise SystemExit(f"Another run seems active (lock: {self.path}). "
                             "Delete it only if no backup is running.")
        self.path.write_text(str(os.getpid()), encoding="utf-8")
        return self

    def __exit__(self, *exc):
        self.path.unlink(missing_ok=True)


def unique_snapshot_dir(dest, label):
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    slug = re.sub(r"[^a-z0-9]+", "-", label.lower()).strip("-") if label else ""
    base = f"{stamp}-{slug}" if slug else stamp
    candidate, n = Path(dest) / base, 2
    while candidate.exists():
        candidate = Path(dest) / f"{base}-{n}"
        n += 1
    return candidate


def write_report(dest, report):
    report_dir = Path(dest) / "reports"
    report_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    base, n = f"report-{stamp}", 2
    while (report_dir / f"{base}.json").exists():
        base = f"report-{stamp}-{n}"
        n += 1
    json_path = report_dir / f"{base}.json"
    txt_path = report_dir / f"{base}.txt"
    json_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    lines = [f"NightVault {report['action']} report",
             f"Time: {report['time']}",
             f"Snapshot: {report.get('snapshot', '-')}",
             f"Files: {report.get('files', 0)}  "
             f"Copied: {report.get('copied', 0)}  "
             f"Reused: {report.get('reused', 0)}  "
             f"Skipped: {report.get('skipped', 0)}",
             f"Data copied: {human_size(report.get('bytes_copied', 0))} of "
             f"{human_size(report.get('bytes_total', 0))} total"]
    if report.get("problems"):
        lines.append("Problems:")
        lines += [f"  {p}" for p in report["problems"]]
    txt_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return txt_path


def cmd_backup(args, cfg):
    sources = args.source or cfg["sources"]
    dest = args.dest or cfg["destination"]
    if not sources or not dest:
        raise SystemExit("Set sources and destination in the config, "
                         "or pass --source and --dest.")
    patterns = list(cfg["exclude"]) + list(args.exclude or [])
    setup_logging(dest, args.dry_run)
    entries, skipped = scan_sources(sources, dest, patterns)

    prev = snapshots(dest)[-1] if snapshots(dest) else None
    prev_files = {}
    if prev:
        for item in read_manifest(prev)["files"]:
            prev_files[(item["source"], item["rel"])] = item

    plan = []
    for e in entries:
        digest = sha256_of(e["path"])
        old = prev_files.get((e["source"], e["rel"]))
        unchanged = bool(old and old["sha256"] == digest
                         and (prev / old["stored"]).is_file())
        plan.append({**e, "sha256": digest, "size": e["path"].stat().st_size,
                     "changed": not unchanged,
                     "stored": f"files/{e['source']}/{e['rel']}",
                     "prev_stored": old["stored"] if unchanged else None})

    copied = [p for p in plan if p["changed"]]
    reused = [p for p in plan if not p["changed"]]
    log.info("Backup plan: %d file(s), %d to copy (%s), %d unchanged, %d skipped",
             len(plan), len(copied),
             human_size(sum(p["size"] for p in copied)), len(reused), len(skipped))
    for p in copied:
        log.info("  copy   %s/%s", p["source"], p["rel"])
    for s in skipped:
        log.info("  skip   %s", s)

    if args.dry_run:
        log.info("Dry run: nothing was written.")
        return 0

    snap = unique_snapshot_dir(dest, args.label)
    with Lock(dest):
        for p in plan:
            target = snap / p["stored"]
            target.parent.mkdir(parents=True, exist_ok=True)
            if p["changed"]:
                shutil.copy2(p["path"], target)
            else:
                try:
                    os.link(prev / p["prev_stored"], target)
                except OSError:
                    shutil.copy2(prev / p["prev_stored"], target)
        manifest = {
            "created": datetime.now().isoformat(timespec="seconds"),
            "label": args.label or "",
            "sources": [str(Path(s).expanduser()) for s in sources],
            "files": [{k: p[k] for k in ("source", "rel", "stored", "size",
                                          "sha256", "changed")} for p in plan],
            "skipped": skipped,
        }
        (snap / MANIFEST).write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    report = {"action": "backup", "time": manifest["created"],
              "snapshot": snap.name, "files": len(plan),
              "copied": len(copied), "reused": len(reused),
              "skipped": len(skipped),
              "bytes_copied": sum(p["size"] for p in copied),
              "bytes_total": sum(p["size"] for p in plan), "problems": []}
    report_path = write_report(dest, report)
    log.info("Snapshot saved: %s", snap)
    log.info("Report: %s", report_path)
    if args.prune:
        return cmd_prune(args, cfg, dest_override=dest)
    return 0


def pick_snapshot(dest, name):
    snaps = snapshots(dest)
    if not snaps:
        raise SystemExit(f"No snapshots found in {dest}")
    if not name or name == "latest":
        return snaps[-1]
    for snap in snaps:
        if snap.name == name:
            return snap
    raise SystemExit(f"Snapshot not found: {name}. Run the list command to see names.")


def cmd_list(args, cfg):
    dest = args.dest or cfg["destination"]
    setup_logging(dest, dry_run=True)
    snaps = snapshots(dest)
    if not snaps:
        log.info("No snapshots in %s", dest)
        return 0
    for snap in snaps:
        m = read_manifest(snap)
        total = sum(f["size"] for f in m["files"])
        log.info("%s  %s  %d file(s), %s%s", snap.name, m["created"],
                 len(m["files"]), human_size(total),
                 f"  [{m['label']}]" if m.get("label") else "")
    return 0


def cmd_verify(args, cfg):
    dest = args.dest or cfg["destination"]
    setup_logging(dest, args.dry_run)
    snap = pick_snapshot(dest, args.snapshot)
    manifest = read_manifest(snap)
    problems = []
    for item in manifest["files"]:
        stored = snap / item["stored"]
        if not stored.is_file():
            problems.append(f"missing: {item['source']}/{item['rel']}")
        elif sha256_of(stored) != item["sha256"]:
            problems.append(f"changed since backup: {item['source']}/{item['rel']}")
    ok = len(manifest["files"]) - len(problems)
    log.info("Verify %s: %d/%d file(s) OK", snap.name, ok, len(manifest["files"]))
    for p in problems:
        log.info("  %s", p)
    if not args.dry_run:
        write_report(dest, {"action": "verify",
                            "time": datetime.now().isoformat(timespec="seconds"),
                            "snapshot": snap.name, "files": len(manifest["files"]),
                            "copied": 0, "reused": ok, "skipped": 0,
                            "bytes_copied": 0,
                            "bytes_total": sum(f["size"] for f in manifest["files"]),
                            "problems": problems})
    return 1 if problems else 0


def cmd_restore(args, cfg):
    dest = args.dest or cfg["destination"]
    setup_logging(dest, args.dry_run)
    snap = pick_snapshot(dest, args.snapshot)
    manifest = read_manifest(snap)
    target_root = Path(args.to).expanduser()
    done, refused = 0, []
    for item in manifest["files"]:
        target = target_root / item["source"] / item["rel"]
        if target.exists() and not args.overwrite:
            refused.append(str(target))
            continue
        log.info("  %s %s", "would restore" if args.dry_run else "restore", target)
        if not args.dry_run:
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(snap / item["stored"], target)
        done += 1
    log.info("%s %d file(s) from %s to %s",
             "Dry run, would restore" if args.dry_run else "Restored",
             done, snap.name, target_root)
    for r in refused:
        log.info("  kept existing file (use --overwrite): %s", r)
    return 1 if refused else 0


def cmd_prune(args, cfg, dest_override=None):
    dest = dest_override or args.dest or cfg["destination"]
    keep = args.keep if getattr(args, "keep", None) is not None else cfg["keep_last"]
    if keep < 1:
        raise SystemExit("--keep must be at least 1. The newest snapshot is never deleted.")
    setup_logging(dest, args.dry_run)
    snaps = snapshots(dest)
    old = snaps[:-keep] if len(snaps) > keep else []
    if not old:
        log.info("Prune: %d snapshot(s), keeping last %d. Nothing to delete.",
                 len(snaps), keep)
        return 0
    for snap in old:
        log.info("  %s %s", "would delete" if args.dry_run else "delete", snap.name)
        if not args.dry_run:
            shutil.rmtree(snap)
    log.info("%s %d old snapshot(s), kept %d.",
             "Dry run, would delete" if args.dry_run else "Deleted", len(old), keep)
    return 0


def cmd_schedule(args, cfg):
    setup_logging(None, dry_run=True)
    script = Path(__file__).resolve()
    config = Path(args.config).resolve() if args.config else Path("config.json").resolve()
    hour, minute = args.time.split(":")
    if args.platform == "windows":
        cmd = (f'schtasks /create /tn "NightVault Backup" /sc daily /st {args.time} '
               f'/tr "\\"{sys.executable}\\" \\"{script}\\" --config \\"{config}\\" '
               f'backup --prune"')
        log.info("Run this once in Command Prompt to schedule a daily backup:")
    else:
        cmd = (f"{int(minute)} {int(hour)} * * * {sys.executable} {script} "
               f"--config {config} backup --prune")
        log.info("Add this line with `crontab -e` for a daily backup:")
    log.info("  %s", cmd)
    log.info("Nothing was installed. This command only prints the line.")
    return 0


def cmd_status(args, cfg):
    dest = args.dest or cfg["destination"]
    setup_logging(dest, dry_run=True)
    snaps = snapshots(dest)
    log.info("Destination: %s", dest or "(not set)")
    log.info("Sources: %s", ", ".join(cfg["sources"]) or "(not set)")
    log.info("Snapshots: %d (keep last %d)", len(snaps), cfg["keep_last"])
    if snaps:
        m = read_manifest(snaps[-1])
        log.info("Latest: %s at %s, %d file(s)", snaps[-1].name,
                 m["created"], len(m["files"]))
    return 0


def build_parser():
    p = argparse.ArgumentParser(prog="vault_run.py",
                                description="Incremental backups with verify and restore.")
    p.add_argument("--config", help="JSON config file (see config.example.json)")
    sub = p.add_subparsers(dest="command", required=True)

    def common(sp):
        sp.add_argument("--dest", help="backup destination folder")
        sp.add_argument("--dry-run", action="store_true",
                        help="show the plan, write nothing")

    b = sub.add_parser("backup", help="take a new snapshot")
    common(b)
    b.add_argument("--source", action="append", help="folder to back up (repeatable)")
    b.add_argument("--exclude", action="append", help="name pattern to skip, e.g. '*.tmp'")
    b.add_argument("--label", default="", help="short label added to the snapshot name")
    b.add_argument("--prune", action="store_true", help="apply retention after backup")
    b.add_argument("--keep", type=int, help="snapshots to keep when pruning")
    b.set_defaults(func=cmd_backup)

    li = sub.add_parser("list", help="list snapshots")
    li.add_argument("--dest")
    li.set_defaults(func=cmd_list)

    v = sub.add_parser("verify", help="check a snapshot against its hashes")
    common(v)
    v.add_argument("snapshot", nargs="?", default="latest")
    v.set_defaults(func=cmd_verify)

    r = sub.add_parser("restore", help="restore a snapshot to a folder")
    common(r)
    r.add_argument("snapshot", nargs="?", default="latest")
    r.add_argument("--to", required=True, help="folder to restore into")
    r.add_argument("--overwrite", action="store_true")
    r.set_defaults(func=cmd_restore)

    pr = sub.add_parser("prune", help="delete snapshots older than the keep count")
    common(pr)
    pr.add_argument("--keep", type=int)
    pr.set_defaults(func=cmd_prune)

    sc = sub.add_parser("schedule", help="print a cron or Task Scheduler line")
    sc.add_argument("--time", default="02:30", help="daily time, HH:MM")
    sc.add_argument("--platform", choices=("cron", "windows"), default="cron")
    sc.set_defaults(func=cmd_schedule)

    st = sub.add_parser("status", help="show config and latest snapshot")
    st.add_argument("--dest")
    st.set_defaults(func=cmd_status)
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    cfg = load_config(args.config)
    return args.func(args, cfg)


if __name__ == "__main__":
    sys.exit(main())
