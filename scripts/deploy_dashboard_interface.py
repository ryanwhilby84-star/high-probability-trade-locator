"""Publish compiled UI using Vercel's existing content-addressed data files."""
import hashlib
import json
import os
from pathlib import Path
import time
import urllib.parse
import urllib.request

HOST = "institutional.ztack.co.uk"
TEAM = urllib.parse.quote(os.environ["VERCEL_ORG_ID"], safe="")
PROJECT = os.environ["VERCEL_PROJECT_ID"]
TOKEN = os.environ["VERCEL_TOKEN"]
BASE = "https://api.vercel.com"
HEADERS = {"Authorization": "Bearer " + TOKEN}


def api(path, payload=None, method=None):
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(BASE + path + ("&" if "?" in path else "?") + "teamId=" + TEAM,
        data=data, headers={**HEADERS, "Content-Type": "application/json"}, method=method)
    with urllib.request.urlopen(req, timeout=60) as response:
        return json.load(response)


def flatten(nodes, prefix=""):
    """The deployment source tree has a virtual src root; it is not a file path."""
    for node in nodes:
        name = node["name"]
        path = prefix + name
        if node["type"] == "directory":
            yield from flatten(node.get("children", []), "" if not prefix and name == "src" else path + "/")
        else:
            yield {"file": path, "sha": node["uid"]}


def main():
    alias = api("/v4/aliases/" + HOST)
    if alias.get("projectId") != PROJECT:
        raise SystemExit("Production hostname belongs to another project")
    original = alias.get("deploymentId") or alias["deployment"]["id"]
    files = list(flatten(api("/v6/deployments/" + original + "/files")))
    # CLI --archive=tgz deployments expose an archive instead of individual files.
    if len(files) == 1 and files[0]["file"] == ".vercel/source.tgz.part1":
        import tarfile
        import tempfile
        from pathlib import PurePosixPath
        digest = files[0]["sha"]
        url = BASE + f"/v7/deployments/{original}/files/{digest}?teamId={TEAM}"
        with tempfile.TemporaryFile() as stream:
            checksum = hashlib.sha1()
            with urllib.request.urlopen(urllib.request.Request(url, headers=HEADERS), timeout=180) as response:
                while chunk := response.read(1024 * 1024):
                    checksum.update(chunk)
                    stream.write(chunk)
            if checksum.hexdigest() != digest:
                raise SystemExit("Archive digest mismatch")
            stream.seek(0)
            with tarfile.open(fileobj=stream, mode="r:gz") as archive:
                members = {str(PurePosixPath(m.name)): m for m in archive if m.isfile()}
                roots = [p[:-10] for p in members if p.endswith("index.html") and
                         p[:-10] + "data/cot_weekly_inspector_latest.json" in members]
                print("Static export roots:", roots, flush=True)
                if len(roots) != 1 or roots[0] not in ("", "static/", "dist/", ".vercel/output/static/"):
                    raise SystemExit("Cannot identify unique static dashboard")
                prefix = roots[0]
                files = []
                for path, member in members.items():
                    if not path.startswith(prefix):
                        continue
                    name = path[len(prefix):]
                    if name == "index.html" or name.startswith("assets/"):
                        continue
                    if any(part.startswith(".") for part in PurePosixPath(name).parts) or name.startswith("/"):
                        raise SystemExit("Unexpected private file in static export")
                    if not name.startswith("data/") and name not in ("favicon.ico", "vite.svg", "robots.txt"):
                        raise SystemExit("Unexpected static file: " + name)
                    if name == "vercel.json":
                        raise SystemExit("Review routing configuration before publication")
                    data = archive.extractfile(member).read()
                    sha = hashlib.sha1(data).hexdigest()
                    req = urllib.request.Request(BASE + "/v2/files?teamId=" + TEAM, data=data, method="POST",
                        headers={**HEADERS, "Content-Type": "application/octet-stream",
                                 "Content-Length": str(len(data)), "x-vercel-digest": sha})
                    with urllib.request.urlopen(req, timeout=180):
                        pass
                    files.append({"file": "static/" + name, "sha": sha, "size": len(data)})
    by_path = {entry["file"]: entry for entry in files}
    required = ("confluence_bootstrap_latest.json", "confluence_history_manifest.json",
                "cot_weekly_inspector_latest.json")
    for name in required:
        if "static/data/" + name not in by_path:
            raise SystemExit("Production source missing required data: " + name)
    # Retain every published data and public asset by digest. Only compiled UI is replaced.
    retained = [entry for entry in files if entry["file"] != "static/index.html"
                and not entry["file"].startswith("static/assets/")]
    data_before = {entry["file"]: entry["sha"] for entry in files if entry["file"].startswith("static/data/")}
    root = Path("web-dashboard/dist-ui")
    # Older releases predate the small attention snapshot. Derive it from their
    # immutable Inspector export, without recalculating or replacing any history.
    snapshot_path = "static/data/cot_attention_80_20_latest.json"
    if snapshot_path not in by_path:
        import subprocess
        import tempfile
        with tempfile.TemporaryDirectory() as temp:
            temp_root = Path(temp)
            folder = temp_root / "public/data"
            folder.mkdir(parents=True)
            source_url = "https://" + HOST + "/data/cot_weekly_inspector_latest.json"
            with urllib.request.urlopen(source_url, timeout=60) as response:
                inspector = response.read()
            expected_sha = by_path["static/data/cot_weekly_inspector_latest.json"]["sha"]
            if hashlib.sha1(inspector).hexdigest() != expected_sha:
                raise SystemExit("Inspector differs from baseline deployment")
            (folder / "cot_weekly_inspector_latest.json").write_bytes(inspector)
            subprocess.run(["node", "--input-type=module", "-e",
                "import { buildAttentionSnapshot } from './web-dashboard/scripts/buildAttentionSnapshot.mjs'; buildAttentionSnapshot(process.argv[1])",
                str(temp_root)], check=True)
            target = root / "data/cot_attention_80_20_latest.json"
            target.parent.mkdir(exist_ok=True)
            target.write_bytes((folder / "cot_attention_80_20_latest.json").read_bytes())
    html = (root / "index.html").read_text()
    if "/assets/" not in html:
        raise SystemExit("Compiled app entry is missing")
    new_files = []
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        data = path.read_bytes()
        sha = hashlib.sha1(data).hexdigest()
        req = urllib.request.Request(BASE + "/v2/files?teamId=" + TEAM, data=data, method="POST",
            headers={**HEADERS, "Content-Type": "application/octet-stream",
                     "Content-Length": str(len(data)), "x-vercel-digest": sha})
        for attempt in range(3):
            try:
                with urllib.request.urlopen(req, timeout=60):
                    pass
                break
            except Exception:
                if attempt == 2:
                    raise
                time.sleep(2)
        new_files.append({"file": "static/" + path.relative_to(root).as_posix(),
                          "sha": sha, "size": len(data)})
    print("Reusing", len(data_before), "data files; uploading", len(new_files), "interface files", flush=True)
    # Check again before publication so a data release cannot be replaced with an older snapshot.
    current = api("/v4/aliases/" + HOST)
    if (current.get("deploymentId") or current["deployment"]["id"]) != original:
        raise SystemExit("Production changed during build; rerun against its new data")
    result = api("/v13/deployments", {
        "name": "high-probability-trade-locator", "project": PROJECT, "target": "production",
        "files": retained + new_files, "version": 2,
        "projectSettings": {"framework": None, "rootDirectory": None, "buildCommand": "echo prebuilt",
                            "installCommand": "echo prebuilt", "outputDirectory": "static"},
        "meta": {"hptl_interface_sha": os.environ.get("GITHUB_SHA", ""), "hptl_data_deployment": original}
    })
    deployment = result["id"]
    print("Deployment:", deployment, result["url"], flush=True)
    for _ in range(60):
        status = api("/v13/deployments/" + deployment)
        state = status.get("readyState")
        if state == "READY":
            break
        if state in ("ERROR", "CANCELED"):
            raise SystemExit("Deployment failed: " + str(status.get("errorMessage") or state))
        time.sleep(5)
    else:
        raise SystemExit("Deployment did not become ready")
    published = list(flatten(api("/v6/deployments/" + deployment + "/files")))
    data_after = {entry["file"]: entry["sha"] for entry in published if entry["file"].startswith("static/data/")}
    expected_data = dict(data_before)
    for entry in new_files:
        if entry["file"].startswith("static/data/"):
            expected_data[entry["file"]] = entry["sha"]
    if expected_data != data_after:
        raise SystemExit("Published data digests differ")
    from connect_production_domain import connect
    connect(deployment)
    # Confirm the public domain serves this exact interface, not a cached earlier release.
    def verify_public(path, expected):
        for attempt in range(12):
            url = "https://" + HOST + "/" + path + "?verify=" + str(time.time_ns())
            try:
                request = urllib.request.Request(url, headers={"Cache-Control": "no-cache"})
                with urllib.request.urlopen(request, timeout=30) as response:
                    actual = response.read()
                if hashlib.sha256(actual).digest() == hashlib.sha256(expected).digest():
                    return
            except (OSError, TimeoutError):
                pass
            if attempt < 11:
                print("Waiting for hostname propagation:", path, flush=True)
                time.sleep(5)
        raise SystemExit("Live asset does not match build after propagation wait: " + path)
    verify_public("", (root / "index.html").read_bytes())
    for path in root.glob("assets/*"):
        verify_public("assets/" + path.name, path.read_bytes())
    print("Verified live interface and unchanged production data:", "https://" + HOST, flush=True)


if __name__ == "__main__":
    main()
