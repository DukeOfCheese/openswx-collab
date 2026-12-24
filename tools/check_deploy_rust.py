"""Check the Rust server's deployment files: deploy/Dockerfile.rust and deploy/docker-compose.rust*.yml.

    python tools/check_deploy_rust.py              # the files themselves (needs pyyaml)
    python tools/check_deploy_rust.py --docker     # and build, start and use each Compose variant
                                                   # (needs Docker, and pyyaml + websockets)

The successor of tools/check_deploy.py for the Rust server (that one checks the Python server's image and
Compose file, which stay until the Python server is retired).

Without Docker it reads the files: every OSWX_COLLAB_* variable they set is a setting the Rust server reads
(crates/server/src/config.rs, crates/serverd/src/lib.rs) and none is a retired one; none passes
OSWX_COLLAB_DIRECTORY_GRACE empty, which the server refuses; deploy/.env.example
offers every variable the Compose files read; the build context and every COPY source exist; the image's
command is the server's binary; the image runs as an unprivileged user and checks /api/health; the server
is published on 127.0.0.1 only; the Compose network has a fixed private subnet that the server trusts as
its proxy (OSWX_COLLAB_TRUSTED_PROXIES); the volumes are declared.

With --docker it then builds the image and, for each variant (SQLite; PostgreSQL; PostgreSQL + Garage),
starts the stack on a free port of 127.0.0.1 under a Compose project of its own, and checks: the
container becomes healthy; /api/health and /api/server answer; an account, an organisation, a project and
a document are made and the document is edited over the WebSocket (protocol 2); the server sees the TLS
proxy's connections as coming from the Compose network's gateway, believes X-Forwarded-For from it, and
keeps its sign-in limit per forwarded address; after a restart the edit is still there and state 0 comes
back from storage; on PostgreSQL the change is a row there. Each stack is removed afterwards with its
volumes (`down -v`); the built image is kept unless --remove-image is given.

The cluster file deploy/docker-compose.rust-cluster.yml (two servers, PostgreSQL, Garage, a Caddy proxy and
deploy/Caddyfile.cluster) is checked as well. Statically: every OSWX_COLLAB_* it sets is a setting; the two
servers are alike but for OSWX_COLLAB_NODE_ADDRESS; the cluster secret is required; stop_grace_period is
at least DRAIN_GRACE + SHUTDOWN_TIMEOUT + 2 (the defaults, read from config.rs); the proxy health-checks
/api/ready. With --docker it also: starts the cluster, waits until it is healthy through the proxy, edits a
document over a WebSocket through the proxy, `docker compose stop`s the server that holds the document
(the client is closed 4410 and welcomed again through the proxy at the same seq), starts it again, and
`docker compose kill`s the server that holds it now, with its restart policy removed first (welcomed again
by the other server after NODE_DEAD_AFTER, and within 15 s). The proxy is published on 127.0.0.1 only, so
it trusts the network's gateway: an X-Forwarded-For sent from the host reaches the servers as the client
address, and a forged one cannot win. --cluster-only (with --docker) runs only the cluster, under the
Compose project `oswxcluster`.
"""
from __future__ import annotations

import argparse
import ipaddress
import json
import re
import secrets
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
DEPLOY = ROOT / "deploy"
PREFIX = "OSWX_COLLAB_"
BASE = "deploy/docker-compose.rust.yml"
POSTGRES = "deploy/docker-compose.rust-postgres.yml"
S3 = "deploy/docker-compose.s3.yml"
CLUSTER = "deploy/docker-compose.rust-cluster.yml"
CADDYFILE = "deploy/Caddyfile.cluster"
CLUSTER_PROJECT = "oswxcluster"
GATEWAY = "172.30.87.1"
IMAGE = "openswx-collab-server-rust:local"
failures: list[str] = []


def check(ok: bool, what: str) -> None:
    print(("ok   " if ok else "FAIL ") + what, flush=True)
    if not ok:
        failures.append(what)


def rust_settings() -> tuple[set[str], set[str]]:
    """The OSWX_COLLAB_* names the Rust server reads, and the retired ones it reads only to refuse to
    start while they are set (their error says "unset: ...")."""
    config = (ROOT / "crates/server/src/config.rs").read_text(encoding="utf-8")
    read = set(re.findall(r'e\.\w+\(\s*"([A-Z0-9_]+)"', config))
    retired = set(re.findall(r'ConfigError::new\(\s*"([A-Z0-9_]+)",\s*"unset\b', config))
    serverd = (ROOT / "crates/serverd/src/lib.rs").read_text(encoding="utf-8")
    program = set(re.findall(r'const \w+: &str = "OSWX_COLLAB_([A-Z0-9_]+)";', serverd))
    return {PREFIX + n for n in (read | program) - retired}, {PREFIX + n for n in retired}


def load(path: str) -> dict:
    return yaml.safe_load((ROOT / path).read_text(encoding="utf-8"))


def may_be_empty(value: object) -> bool:
    """Whether a Compose environment value can reach the server empty: written empty, or a variable
    with no default (`$X`, `${X}`) or an empty one (`${X-}`, `${X:-}`)."""
    text = "" if value is None else str(value).strip()
    return not text or re.fullmatch(r"\$(\{[A-Z0-9_]+(:?-)?\}|[A-Z0-9_]+)", text) is not None


def grace_checks(path: str, services: dict) -> None:
    """The server refuses to start with an empty OSWX_COLLAB_DIRECTORY_GRACE (it is a number; the other
    settings of a split server may be empty, which is one database)."""
    name = PREFIX + "DIRECTORY_GRACE"
    empty = sorted(s for s, v in services.items()
                   if name in v.get("environment", {}) and may_be_empty(v["environment"][name]))
    check(not empty, f"{path} passes {name} to no server empty (empty in: {empty or 'none'})")


def static_checks() -> None:
    known, retired = rust_settings()
    docker = (DEPLOY / "Dockerfile.rust").read_text(encoding="utf-8")
    base, postgres, s3 = load(BASE), load(POSTGRES), load(S3)
    server = base["services"]["server"]
    env = {**server["environment"], **postgres["services"]["server"]["environment"],
           **s3["services"]["server"]["environment"]}
    used = {k for k in env if k.startswith(PREFIX)} | set(re.findall(r"(OSWX_COLLAB_[A-Z0-9_]+)=", docker))
    check(used <= known and not used & retired,
          f"every OSWX_COLLAB_ variable in Dockerfile.rust and the Rust Compose files is a setting of the "
          f"Rust server ({len(used)} used; unknown: {sorted(used - known) or 'none'}; retired: "
          f"{sorted(used & retired) or 'none'})")
    for path, stack in ((BASE, base), (POSTGRES, postgres), (S3, s3)):
        grace_checks(path, stack["services"])
    aws = {k for k in env if k.startswith("AWS_")}
    check(aws <= {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_DEFAULT_REGION",
                  "AWS_REGION"}, f"the AWS_ variables are ones the server reads ({sorted(aws)})")

    example = (DEPLOY / ".env.example").read_text(encoding="utf-8")
    wanted = set(re.findall(r"\$\{([A-Z0-9_]+)", json.dumps(base) + json.dumps(postgres) + json.dumps(s3)))
    offered = set(re.findall(r"^([A-Z0-9_]+)=", example, re.M))
    check(wanted <= offered, f".env.example offers every variable the Rust Compose files read "
                             f"(missing: {sorted(wanted - offered) or 'none'})")

    build = server.get("build", {})
    copies = re.findall(r"^COPY (?!--from)(.+) \S+$", docker, re.M)
    sources = [s for line in copies for s in line.split()]
    check(build.get("context") == ".." and build.get("dockerfile") == "deploy/Dockerfile.rust"
          and all((ROOT / s).exists() for s in sources) and "rust-toolchain.toml" not in sources,
          f"the build context and every COPY source exist, without rust-toolchain.toml ({sources})")
    check(server.get("image") == IMAGE, f"the Compose file names the image it builds ({server.get('image')})")

    cargo = (ROOT / "crates/serverd/Cargo.toml").read_text(encoding="utf-8")
    binary = re.search(r'\[\[bin\]\]\s*name = "([^"]+)"', cargo).group(1)
    cmd = json.loads(re.search(r"^CMD (\[.+\])$", docker, re.M).group(1))
    check(cmd[:2] == [binary, "serve"] and cmd[cmd.index("--host") + 1] == "0.0.0.0"
          and f"/target/release/{binary}" in docker,
          f"the image runs the server's binary {binary!r} with `serve --host 0.0.0.0` ({cmd})")
    user = re.findall(r"^USER (\S+)$", docker, re.M)
    check(bool(user) and user[-1] not in ("root", "0"), f"the image runs as an unprivileged user ({user})")
    joined = re.sub(r"\\\n\s*", " ", docker)  # continuation lines as one
    check(bool(re.search(r"^HEALTHCHECK .*/api/health", joined, re.M)), "the image checks /api/health")

    ports = server.get("ports", [])
    check(len(ports) == 1 and str(ports[0]).startswith("127.0.0.1:") and str(ports[0]).endswith(":8787"),
          f"the server is published on 127.0.0.1 only ({ports})")
    nofile = server.get("ulimits", {}).get("nofile", {})
    check(isinstance(nofile, dict) and min(int(nofile.get("soft", 0)), int(nofile.get("hard", 0))) >= 65536,
          f"the server may open 65,536 files, above MAX_CONNECTIONS (Docker's soft default is 1,024): {nofile}")
    grace = str(server.get("stop_grace_period", "10s"))
    check(grace.endswith("s") and float(grace[:-1]) >= 10,
          f"docker stop waits at least 10 s, more than the server's 8 s stop ({grace})")

    # The host's TLS proxy reaches the server from the Compose network's gateway: the network has a fixed
    # subnet, and the server trusts exactly that subnet's X-Forwarded-For.
    subnets = [c.get("subnet") for c in base.get("networks", {}).get("default", {}).get("ipam", {}).get("config", [])]
    trusted = server["environment"].get("OSWX_COLLAB_TRUSTED_PROXIES")
    default = re.fullmatch(r"\$\{NETWORK_SUBNET:-([^}]+)\}", trusted or "")
    try:
        net = ipaddress.ip_network(default.group(1)) if default else None
    except ValueError:
        net = None
    check(len(subnets) == 1 and subnets[0] == trusted and net is not None and net.version == 4
          and 8 <= net.prefixlen and net.is_private,
          f"the Compose network has a fixed private subnet and the server trusts it as its proxy "
          f"(subnet {subnets}, OSWX_COLLAB_TRUSTED_PROXIES {trusted!r})")

    db = postgres["services"]["server"]["environment"].get("OSWX_COLLAB_DATABASE_URL", "")
    check(db.startswith("postgres://") and "healthcheck" in postgres["services"]["db"]
          and postgres["services"]["server"]["depends_on"]["db"]["condition"] == "service_healthy",
          "the PostgreSQL file points the server at its database and waits for it to be healthy")
    check(set(base.get("volumes", {})) == {"rust-data"} and set(postgres.get("volumes", {})) == {"rust-db"}
          and any(str(v).startswith("rust-data:/data") for v in server.get("volumes", [])),
          "the named volumes are declared, apart from the Python stack's")
    check(base.get("name") == "openswx-collab-rust", f"the Compose project has its own name ({base.get('name')})")


def default_seconds(name: str) -> float:
    """A default of Settings (`name: 8.0,` in its Default impl in config.rs)."""
    config = (ROOT / "crates/server/src/config.rs").read_text(encoding="utf-8")
    return float(re.search(rf"^\s+{name}: ([0-9.]+),$", config, re.M).group(1))


def seconds(text: str) -> float:
    m = re.fullmatch(r"([0-9.]+)(s|m)?", str(text))
    return float(m.group(1)) * (60 if m.group(2) == "m" else 1) if m else 0.0


def cluster_static_checks() -> None:
    known, retired = rust_settings()
    path = ROOT / CLUSTER
    check(path.exists() and (ROOT / CADDYFILE).exists(), f"{CLUSTER} and {CADDYFILE} exist")
    if not path.exists() or not (ROOT / CADDYFILE).exists():
        return
    compose_file = load(CLUSTER)
    caddyfile = (ROOT / CADDYFILE).read_text(encoding="utf-8")
    services = compose_file["services"]
    check({"db", "garage", "node1", "node2", "proxy"} <= set(services), f"the cluster file has db, garage, "
          f"node1, node2 and proxy ({sorted(services)})")
    n1, n2 = services["node1"], services["node2"]
    e1, e2 = n1["environment"], n2["environment"]
    used = {k for s in (n1, n2) for k in s["environment"] if k.startswith(PREFIX)}
    check(used <= known and not used & retired,
          f"every OSWX_COLLAB_ variable of the cluster file is a setting of the Rust server ({len(used)} used; "
          f"unknown: {sorted(used - known) or 'none'}; retired: {sorted(used & retired) or 'none'})")
    grace_checks(CLUSTER, services)
    differ = {k for k in set(e1) | set(e2) if e1.get(k) != e2.get(k)}
    check(differ == {PREFIX + "NODE_ADDRESS"} and e1[PREFIX + "NODE_ADDRESS"] == "http://node1:8787"
          and e2[PREFIX + "NODE_ADDRESS"] == "http://node2:8787",
          f"the two servers are alike but for OSWX_COLLAB_NODE_ADDRESS, which is each one's own "
          f"(differ: {sorted(differ)})")
    keys = {k: v for k, v in n1.items() if k != "environment"}
    others = {k: v for k, v in n2.items() if k != "environment"}
    check(keys == others and n1["image"] == IMAGE and n1.get("build", {}).get("dockerfile") == "deploy/Dockerfile.rust",
          "the two servers have the same image, build and settings (neither is pulled)")
    check(re.fullmatch(r"\$\{OSWX_COLLAB_CLUSTER_SECRET:\?[^}]*\}", str(e1.get(PREFIX + "CLUSTER_SECRET")))
          is not None, "the cluster secret is required, not defaulted")
    dead = float(str(e1.get(PREFIX + "NODE_DEAD_AFTER", "nan")))
    check(4 <= dead <= 8, f"OSWX_COLLAB_NODE_DEAD_AFTER is set, and short enough for a 15 s takeover ({dead})")
    drain, shutdown = default_seconds("drain_grace"), default_seconds("shutdown_timeout")
    need = drain + shutdown + 2
    have = seconds(n1.get("stop_grace_period", "10s"))
    check(have >= need and n2.get("stop_grace_period") == n1.get("stop_grace_period"),
          f"stop_grace_period ({have:g} s) is at least DRAIN_GRACE {drain:g} + SHUTDOWN_TIMEOUT {shutdown:g} "
          f"+ 2 = {need:g} s")
    subnets = [c.get("subnet") for c in compose_file["networks"]["cluster"]["ipam"]["config"]]
    trusted = e1.get(PREFIX + "TRUSTED_PROXIES")
    gateways = [c.get("gateway") for c in compose_file["networks"]["cluster"]["ipam"]["config"]]
    check(gateways == [GATEWAY], f"the network's gateway is fixed ({gateways})")
    check(re.search(rf"servers\s*\{{\s*trusted_proxies\s+static\s+{re.escape(GATEWAY)}/32\s*\}}", caddyfile)
          is not None, f"the proxy trusts the gateway {GATEWAY}, and only it, as the host's TLS proxy")
    check(subnets == ["172.30.87.0/24"] and trusted == subnets[0]
          and all(s.get("networks") == ["cluster"] for s in services.values()),
          f"one network with a fixed subnet, which the servers trust as their proxy ({subnets}, {trusted!r})")
    proxy = services["proxy"]
    ports = proxy.get("ports", [])
    check(proxy["image"].startswith("caddy:2") and len(ports) == 1 and str(ports[0]).startswith("127.0.0.1:")
          and str(ports[0]).endswith(":8787") and "HOST_PORT" in str(ports[0])
          and any(str(v).startswith("./Caddyfile.cluster:/etc/caddy/Caddyfile") for v in proxy["volumes"]),
          f"the proxy is Caddy with the cluster Caddyfile, published on 127.0.0.1 only ({ports})")
    upstream = re.search(r"reverse_proxy\s+node1:8787\s+node2:8787\s*\{(.*?)\}", caddyfile, re.S)
    body = upstream.group(1) if upstream else ""
    check(upstream is not None and re.search(r"^\s*lb_policy\s+round_robin\s*$", body, re.M)
          and re.search(r"^\s*health_uri\s+/api/ready\s*$", body, re.M)
          and re.search(r"^\s*health_interval\s+1s\s*$", body, re.M)
          and re.search(r"^\s*health_timeout\s+2s\s*$", body, re.M)
          and re.search(r"^\s*fail_duration\s+10s\s*$", body, re.M)
          and re.search(r"^\s*lb_try_duration\s+3s\s*$", body, re.M)
          and re.search(r"^\s*lb_try_interval\s+250ms\s*$", body, re.M),
          "the proxy balances round robin over both servers and health-checks /api/ready")
    db = e1.get(PREFIX + "DATABASE_URL", "")
    check(db.startswith("postgres://") and str(e1.get(PREFIX + "STORAGE_URL", "")).startswith("s3://")
          and set(compose_file.get("volumes", {})) == {"cluster-db", "cluster-garage-meta", "cluster-garage-data"}
          and "healthcheck" in services["db"]
          and all(n["depends_on"]["db"]["condition"] == "service_healthy" for n in (n1, n2)),
          "the servers use PostgreSQL (waited for) and an S3 bucket, and the volumes are declared")
    example = (DEPLOY / ".env.example").read_text(encoding="utf-8")
    wanted = set(re.findall(r"\$\{([A-Z0-9_]+)", json.dumps(compose_file)))
    offered = set(re.findall(r"^#? ?([A-Z0-9_]+)=", example, re.M))
    check(wanted <= offered, f".env.example offers every variable the cluster file reads "
                             f"(missing: {sorted(wanted - offered) or 'none'})")
    check(compose_file.get("name") == "openswx-collab-cluster",
          f"the cluster has its own project name ({compose_file.get('name')})")


# ------------------------------------------------------------------------------------------- docker

def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def pack(v) -> bytes:
    """MessagePack, enough for the frames a client sends here."""
    if v is None:
        return b"\xc0"
    if v is True or v is False:
        return b"\xc3" if v else b"\xc2"
    if isinstance(v, int):
        if 0 <= v < 128:
            return bytes([v])
        return b"\xd3" + struct.pack(">q", v)
    if isinstance(v, float):
        return b"\xcb" + struct.pack(">d", v)
    if isinstance(v, str):
        b = v.encode()
        return (bytes([0xA0 | len(b)]) if len(b) < 32 else b"\xdb" + struct.pack(">I", len(b))) + b
    if isinstance(v, list):
        return b"\xdd" + struct.pack(">I", len(v)) + b"".join(pack(x) for x in v)
    if isinstance(v, dict):
        return b"\xdf" + struct.pack(">I", len(v)) + b"".join(pack(k) + pack(x) for k, x in v.items())
    raise TypeError(type(v))


def unpack(b: bytes):
    """MessagePack as the server writes it (no extension types)."""
    def at(i: int):
        m = b[i]
        if m <= 0x7F:
            return m, i + 1
        if m >= 0xE0:
            return m - 256, i + 1
        if 0x80 <= m <= 0x8F:
            return mapping(m & 0x0F, i + 1)
        if 0x90 <= m <= 0x9F:
            return array(m & 0x0F, i + 1)
        if 0xA0 <= m <= 0xBF:
            n = m & 0x1F
            return b[i + 1:i + 1 + n].decode(), i + 1 + n
        simple = {0xC0: None, 0xC2: False, 0xC3: True}
        if m in simple:
            return simple[m], i + 1
        sized = {0xCC: ">B", 0xCD: ">H", 0xCE: ">I", 0xCF: ">Q", 0xD0: ">b", 0xD1: ">h", 0xD2: ">i",
                 0xD3: ">q", 0xCA: ">f", 0xCB: ">d"}
        if m in sized:
            n = struct.calcsize(sized[m])
            return struct.unpack(sized[m], b[i + 1:i + 1 + n])[0], i + 1 + n
        lengths = {0xD9: (">B", "s"), 0xDA: (">H", "s"), 0xDB: (">I", "s"), 0xC4: (">B", "b"),
                   0xC5: (">H", "b"), 0xC6: (">I", "b"), 0xDC: (">H", "a"), 0xDD: (">I", "a"),
                   0xDE: (">H", "m"), 0xDF: (">I", "m")}
        fmt, kind = lengths[m]
        w = struct.calcsize(fmt)
        n = struct.unpack(fmt, b[i + 1:i + 1 + w])[0]
        j = i + 1 + w
        if kind == "a":
            return array(n, j)
        if kind == "m":
            return mapping(n, j)
        raw = b[j:j + n]
        return (raw.decode() if kind == "s" else raw), j + n

    def array(n: int, i: int):
        out = []
        for _ in range(n):
            v, i = at(i)
            out.append(v)
        return out, i

    def mapping(n: int, i: int):
        out = {}
        for _ in range(n):
            k, i = at(i)
            v, i = at(i)
            out[k] = v
        return out, i

    return at(0)[0]


def http(base: str, method: str, path: str, body=None, token: str | None = None,
         headers: dict | None = None) -> tuple[int, object]:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(base + path, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            raw = r.read()
            return r.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw)
        except ValueError:
            return e.code, raw


def compose(project: str, files: list[str], env_file: Path, *args: str, capture: bool = False):
    cmd = ["docker", "compose", "-p", project]
    for f in files:
        cmd += ["-f", str(ROOT / f)]
    cmd += ["--env-file", str(env_file), *args]
    return subprocess.run(cmd, cwd=ROOT, text=True, capture_output=capture, check=False)


def wait_healthy(base: str, project: str, files: list[str], env_file: Path, service: str = "server") -> bool:
    deadline = time.time() + 300
    while time.time() < deadline:
        r = compose(project, files, env_file, "ps", "--format", "json", service, capture=True)
        out = (r.stdout or "").strip()
        # (One object a line in newer Compose versions, a list in older ones.)
        state = json.loads(out.splitlines()[0]) if out else {}
        if isinstance(state, list):
            state = state[0] if state else {}
        if state.get("Health") == "healthy":
            return True
        time.sleep(3)
    return False


def gateway_of(project: str) -> str:
    """The Compose network's gateway: the address the host's side of the bridge has, from which a proxy
    on the host reaches the published port. Docker reports it only when it was given; otherwise it is
    the subnet's first address, which on Linux the bridge interface confirms."""
    out = subprocess.run(["docker", "network", "inspect", f"{project}_default", "--format",
                          '{"id": {{json .Id}}, "config": {{json .IPAM.Config}}}'],
                         text=True, capture_output=True).stdout
    try:
        network = json.loads(out)
        config = network["config"][0]
    except (ValueError, KeyError, IndexError, TypeError):
        return ""
    if config.get("Gateway"):
        return config["Gateway"]
    gateway = str(next(ipaddress.ip_network(config["Subnet"]).hosts()))
    bridge = subprocess.run(["ip", "-o", "-4", "addr", "show", f"br-{network['id'][:12]}"], text=True,
                            capture_output=True).stdout if sys.platform.startswith("linux") else ""
    if bridge and f" {gateway}/" not in bridge:
        return ""
    return gateway


def use_the_server(base: str, port: int, project: str, files: list[str], env_file: Path,
                   postgres: bool) -> None:
    from websockets.sync.client import connect

    status, _ = http(base, "GET", "/api/health")
    check(status == 200, "GET /api/health answers 200 through the published port")
    r = compose(project, files, env_file, "exec", "-T", "server", "sh", "-c", "ulimit -Sn", capture=True)
    soft = r.stdout.strip()
    check(r.returncode == 0 and soft.isdigit() and int(soft) >= 65536,
          f"the server's container may open at least 65,536 files (`ulimit -Sn`: {soft!r})")
    _, info = http(base, "GET", "/api/server")
    check(isinstance(info, dict) and info.get("protocol") == 2 and info.get("registration") == "first_user"
          and info.get("oauth") == [], f"GET /api/server: protocol 2, first user, no provider ({info})")
    status, reg = http(base, "POST", "/api/auth/register",
                       {"email": "ada@example.com", "password": "correct horse battery", "name": "Ada"})
    token = reg["token"]
    _, org = http(base, "POST", "/api/orgs", {"name": "Robotics"}, token)
    _, project_ = http(base, "POST", f"/api/orgs/{org['id']}/projects", {"name": "Rover"}, token)
    content = {"version": 3, "features": [{"id": "f1", "name": "Boss-Extrude1", "type": "extrude",
                                           "params": {"depth": 10.0}, "suppressed": False}]}
    status, doc = http(base, "POST", f"/api/projects/{project_['id']}/documents",
                       {"name": "Part", "content": content}, token)
    check(status == 201, f"a document is created ({status})")
    with connect(f"ws://127.0.0.1:{port}/api/documents/{doc['id']}/ws", open_timeout=20) as ws:
        ws.send(pack({"t": "hello", "protocol": 2, "token": token, "client_id": "deploy-check",
                      "format_version": 3}))
        welcome = unpack(ws.recv(timeout=20))
        ws.send(pack({"t": "change", "change_id": "c1", "base_seq": 0, "command": "edit_feature",
                      "ops": [{"op": "set", "path": ["features", "f1", "params", "depth"], "value": 20.5}]}))
        answer = None
        for _ in range(20):
            msg = unpack(ws.recv(timeout=20))
            if msg.get("t") in ("change.accepted", "change.rejected"):
                answer = msg
                break
    check(welcome.get("t") == "welcome" and answer == {"t": "change.accepted", "change_id": "c1", "seq": 1},
          f"the document is edited over the WebSocket, protocol 2 ({welcome.get('t')}, {answer})")

    # The proxy's address: what a TLS proxy on the host would be. Ten wrong passwords lock one address
    # out for that email address.
    gateway = gateway_of(project)
    check(bool(gateway), f"the Compose network's gateway is known ({gateway!r})")
    if not gateway:
        return
    def attempts(email: str, forwarded: str | None) -> list[int]:
        h = {"X-Forwarded-For": forwarded} if forwarded else {}
        return [http(base, "POST", "/api/auth/login", {"email": email, "password": "wrong password!"},
                     headers=h)[0] for _ in range(11)]
    plain = attempts("bob@example.com", None)
    as_gateway = http(base, "POST", "/api/auth/login", {"email": "bob@example.com", "password": "wrong password!"},
                      headers={"X-Forwarded-For": gateway})[0]
    other = http(base, "POST", "/api/auth/login", {"email": "bob@example.com", "password": "wrong password!"},
                 headers={"X-Forwarded-For": "203.0.113.7"})[0]
    check(plain[:10] == [401] * 10 and plain[10] == 429 and as_gateway == 429 and other == 401,
          f"the server sees connections through the published port as coming from the gateway {gateway} "
          f"(its limit is that address's), and believes X-Forwarded-For from it (another address has its "
          f"own limit): {plain[-1]}, {as_gateway}, {other}")
    forwarded = attempts("carol@example.com", "198.51.100.4")
    after = http(base, "POST", "/api/auth/login", {"email": "carol@example.com", "password": "wrong password!"},
                 headers={"X-Forwarded-For": "198.51.100.5"})[0]
    spoofed = http(base, "POST", "/api/auth/login", {"email": "carol@example.com", "password": "wrong password!"},
                   headers={"X-Forwarded-For": "198.51.100.4, 198.51.100.5"})[0]
    check(forwarded[10] == 429 and after == 401 and spoofed == 401,
          "the sign-in limit is kept per forwarded address, read from the right (a client's own entry to the "
          f"left is ignored): {forwarded[10]}, {after}, {spoofed}")

    r = compose(project, files, env_file, "restart", "server", capture=True)
    check(r.returncode == 0 and wait_healthy(base, project, files, env_file),
          "the server restarts in order (SIGTERM) and is healthy again")
    _, got = http(base, "GET", f"/api/documents/{doc['id']}/content", token=token)
    check(got["seq"] == 1 and got["content"]["features"][0]["params"]["depth"] == 20.5,
          "after a restart the edit is still there")
    _, first = http(base, "GET", f"/api/documents/{doc['id']}/content?seq=0", token=token)
    depth = first["content"]["features"][0]["params"]["depth"]
    check(depth == 10.0 and isinstance(depth, float), "state 0 comes back from storage unchanged (10.0 is a float)")
    if postgres:
        r = compose(project, files, env_file, "exec", "-T", "db", "psql", "-U", "collab", "-tAc",
                    "select count(*) from changes", capture=True)
        check(r.stdout.strip() == "1", f"the change is a row in PostgreSQL ({r.stdout.strip()!r})")
    logs = compose(project, files, env_file, "logs", "--no-color", "server", capture=True).stdout
    check("correct horse" not in logs and token not in logs, "the log holds no password or token")


def close_code(e: Exception):
    """The code of the close frame a ConnectionClosed carries (else the exception's name)."""
    rcvd = getattr(e, "rcvd", None)
    return rcvd.code if rcvd else getattr(e, "code", type(e).__name__)


def live_nodes(project: str, files: list[str], env_file: Path) -> list[str]:
    r = compose(project, files, env_file, "exec", "-T", "db", "psql", "-U", "collab", "-tAc",
                "select address from nodes where state = 'live' and seen_at > extract(epoch from now()) - 3 "
                "order by address", capture=True)
    return r.stdout.split()


class Edit:
    """A client's WebSocket on a document, through the proxy, speaking protocol 2."""

    def __init__(self, url: str, token: str):
        self.url, self.token, self.ws = url, token, None

    def close(self) -> None:
        if self.ws is not None:
            try:
                self.ws.close()
            except Exception:
                pass
            self.ws = None

    def open(self, last_seq: int | None = None, timeout: float = 20) -> dict:
        from websockets.sync.client import connect

        self.close()
        self.ws = connect(self.url, open_timeout=timeout)
        hello = {"t": "hello", "protocol": 2, "token": self.token, "client_id": "deploy-check",
                 "format_version": 3}
        if last_seq is not None:
            hello["last_seq"] = last_seq
        self.ws.send(pack(hello))
        return self.until(lambda m: m.get("t") in ("welcome", "error"), timeout)

    def until(self, wanted, timeout: float) -> dict:
        end = time.time() + timeout
        while True:
            msg = unpack(self.ws.recv(timeout=max(0.1, end - time.time())))
            if wanted(msg):
                return msg

    def reopen(self, last_seq: int, within: float) -> tuple[dict | None, float]:
        """Reconnects (at once, again and again) until a welcome; how long it took."""
        start = time.time()
        while time.time() - start < within:
            try:
                welcome = self.open(last_seq, timeout=5)
                if welcome.get("t") == "welcome":
                    return welcome, time.time() - start
            except Exception:  # the proxy has no server to give yet, or the server closed: ask again
                pass
            time.sleep(0.25)
        return None, time.time() - start


def holder_of(project: str, files: list[str], env_file: Path, document: str) -> str:
    """The Compose service (node1 or node2) that holds the document's lease."""
    r = compose(project, files, env_file, "exec", "-T", "db", "psql", "-U", "collab", "-tAc",
                "select n.address from room_leases l join nodes n on n.node_id = l.node_id "
                f"where l.document_id = '{document}'", capture=True)
    m = re.fullmatch(r"http://(node[12]):8787", r.stdout.strip())
    return m.group(1) if m else ""


def forwarded_checks(base: str) -> None:
    """The proxy is reached from the host through the network's gateway, which it trusts: an
    X-Forwarded-For sent from the host is the client address the servers see (their sign-in limit is per
    address), and a forged entry to the left of the real one cannot win."""
    def attempts(email: str, forwarded: str) -> list[int]:
        return [http(base, "POST", "/api/auth/login", {"email": email, "password": "wrong password!"},
                     headers={"X-Forwarded-For": forwarded})[0] for _ in range(11)]
    def one(email: str, forwarded: str) -> int:
        return http(base, "POST", "/api/auth/login", {"email": email, "password": "wrong password!"},
                    headers={"X-Forwarded-For": forwarded})[0]
    first = attempts("carol@example.com", "198.51.100.4")
    other = one("carol@example.com", "198.51.100.5")
    spoofed = one("carol@example.com", "198.51.100.4, 198.51.100.5")
    check(first[:10] == [401] * 10 and first[10] == 429 and other == 401 and spoofed == 401,
          "cluster: the X-Forwarded-For sent from the host is the client address the servers see (the "
          "sign-in limit is that address's; another address has its own), and a client's own entry to the "
          f"left of the real one is ignored: {first[10]}, {other}, {spoofed}")


def cluster_checks(port: int, jobs: int, built: bool) -> bool:
    """The cluster file, started, used and stopped. Returns whether the image has been built."""
    work = Path(tempfile.mkdtemp(prefix="oswx-collab-cluster-deploy-"))
    base = f"http://127.0.0.1:{port}"
    files, project = [CLUSTER], CLUSTER_PROJECT
    env_file = work / "cluster.env"
    env_file.write_text("\n".join([
        f"PUBLIC_URL={base}", f"HOST_PORT={port}", f"POSTGRES_PASSWORD={secrets.token_hex(16)}",
        f"S3_ACCESS_KEY=GK{secrets.token_hex(16)}", f"S3_SECRET_KEY={secrets.token_hex(32)}",
        f"GARAGE_RPC_SECRET={secrets.token_hex(32)}", f"OSWX_COLLAB_CLUSTER_SECRET={secrets.token_hex(32)}",
        f"CARGO_BUILD_JOBS={jobs}", ""]), encoding="utf-8")
    client = None
    print(f"\n--- cluster ({Path(CLUSTER).name}) on 127.0.0.1:{port}, project {project}", flush=True)
    try:
        r = compose(project, files, env_file, "up", "-d", *([] if built else ["--build"]))
        built = built or r.returncode == 0
        check(r.returncode == 0, "cluster: `docker compose up` works")
        if r.returncode:
            return built
        healthy = all(wait_healthy(base, project, files, env_file, n) for n in ("node1", "node2"))
        check(healthy, "cluster: both servers become healthy (the image's HEALTHCHECK)")
        if not healthy:
            print(compose(project, files, env_file, "logs", "--tail", "60", capture=True).stdout)
            return built
        ready = False
        for _ in range(60):
            try:
                ready = http(base, "GET", "/api/ready")[0] == 200 and http(base, "GET", "/api/health")[0] == 200
            except OSError:
                ready = False
            if ready:
                break
            time.sleep(1)
        check(ready, "cluster: /api/ready and /api/health answer 200 through the proxy")
        if not ready:
            print(compose(project, files, env_file, "logs", "--tail", "60", capture=True).stdout)
            return built
        r = compose(project, files, env_file, "exec", "-T", "db", "psql", "-U", "collab", "-tAc",
                    "select address from nodes order by address", capture=True)
        check(r.stdout.split() == ["http://node1:8787", "http://node2:8787"],
              f"cluster: both servers are in the cluster's node table ({r.stdout.split()})")

        status, reg = http(base, "POST", "/api/auth/register",
                           {"email": "ada@example.com", "password": "correct horse battery", "name": "Ada"})
        token = reg["token"]
        _, org = http(base, "POST", "/api/orgs", {"name": "Robotics"}, token)
        _, project_ = http(base, "POST", f"/api/orgs/{org['id']}/projects", {"name": "Rover"}, token)
        content = {"version": 3, "features": [{"id": "f1", "name": "Boss-Extrude1", "type": "extrude",
                                               "params": {"depth": 10.0}, "suppressed": False}]}
        status, doc = http(base, "POST", f"/api/projects/{project_['id']}/documents",
                           {"name": "Part", "content": content}, token)
        check(status == 201, f"cluster: a document is created through the proxy ({status})")
        client = Edit(f"ws://127.0.0.1:{port}/api/documents/{doc['id']}/ws", token)
        welcome = client.open()
        client.ws.send(pack({"t": "change", "change_id": "c1", "base_seq": 0, "command": "edit_feature",
                             "ops": [{"op": "set", "path": ["features", "f1", "params", "depth"],
                                      "value": 20.5}]}))
        answer = client.until(lambda m: m.get("t") in ("change.accepted", "change.rejected"), 20)
        check(welcome.get("t") == "welcome" and answer == {"t": "change.accepted", "change_id": "c1", "seq": 1},
              f"cluster: the document is edited over a WebSocket through the proxy ({welcome.get('t')}, {answer})")

        # A server stopped in order: its client is closed 4410 and welcomed again, at the same seq.
        first = holder_of(project, files, env_file, doc["id"])
        check(first in ("node1", "node2"), f"cluster: the document is held by one server ({first!r})")
        if first not in ("node1", "node2"):
            return built
        started = time.time()
        stopping = subprocess.Popen(["docker", "compose", "-p", project, "-f", str(ROOT / CLUSTER),
                                     "--env-file", str(env_file), "stop", first], cwd=ROOT, text=True,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        code = None
        try:
            client.until(lambda m: False, 60)
        except Exception as e:  # ConnectionClosed: the close frame's code
            code = close_code(e)
        closed_after = time.time() - started
        check(code == 4410, f"cluster: `docker compose stop {first}` closes its client with 4410 "
                            f"({code}, after {closed_after:.1f} s)")
        welcome, took = client.reopen(1, 30)
        check(welcome is not None and welcome["seq"] == 1,
              f"cluster: the client is welcomed again through the proxy at the same seq "
              f"({welcome and welcome['seq']}, {took:.1f} s)")
        stopping.wait(timeout=60)
        check(stopping.returncode == 0 and time.time() - started < 20,
              f"cluster: the stopped server stopped within its grace period ({time.time() - started:.1f} s)")
        second = holder_of(project, files, env_file, doc["id"])
        check(second in ("node1", "node2") and second != first,
              f"cluster: the other server holds the document now ({first} -> {second!r})")
        if welcome is None or second == first or not second:
            return built

        # A server that dies: its client is welcomed again within 15 s (dead_after, then a takeover).
        r = compose(project, files, env_file, "start", first, capture=True)
        check(r.returncode == 0 and wait_healthy(base, project, files, env_file, first),
              f"cluster: {first} starts again and is healthy")
        both = []
        for _ in range(30):  # it announces itself to the cluster
            both = live_nodes(project, files, env_file)
            if both == ["http://node1:8787", "http://node2:8787"]:
                break
            time.sleep(1)
        check(len(both) == 2, f"cluster: both servers are live in the node table again ({both})")
        # The restart policy would bring a killed server back within a second, before the others take
        # its documents: remove it for the container about to be killed, so that the other server must.
        container = compose(project, files, env_file, "ps", "-q", second, capture=True).stdout.strip()
        r = subprocess.run(["docker", "update", "--restart=no", container], text=True, capture_output=True)
        check(r.returncode == 0 and bool(container), f"cluster: {second}'s restart policy is removed for the kill")
        dead_after = float(re.search(r'NODE_DEAD_AFTER: "([0-9.]+)"',
                                     (ROOT / CLUSTER).read_text(encoding="utf-8")).group(1))
        killed = time.time()
        r = compose(project, files, env_file, "kill", second, capture=True)
        check(r.returncode == 0, f"cluster: `docker compose kill {second}`")
        code = None
        try:
            client.until(lambda m: False, 30)
        except Exception as e:
            code = close_code(e)
        welcome, _ = client.reopen(1, 15 - (time.time() - killed))
        took = time.time() - killed
        check(welcome is not None and welcome["seq"] == 1 and dead_after - 1 <= took <= 15,
              f"cluster: after `kill {second}` the client (closed {code}) is welcomed again, by the other "
              f"server's takeover, not before NODE_DEAD_AFTER {dead_after:g} s less 1 and within 15 s "
              f"({welcome and welcome['seq']}, {took:.1f} s)")
        third = holder_of(project, files, env_file, doc["id"])
        check(third == first, f"cluster: the surviving server {first} holds the document ({third!r})")
        _, got = http(base, "GET", f"/api/documents/{doc['id']}/content", token=token)
        check(got["seq"] == 1 and got["content"]["features"][0]["params"]["depth"] == 20.5,
              "cluster: the edit is still there")
        forwarded_checks(base)
        logs = compose(project, files, env_file, "logs", "--no-color", capture=True).stdout
        check("correct horse" not in logs and token not in logs
              and env_file.read_text().split("OSWX_COLLAB_CLUSTER_SECRET=")[1].split()[0] not in logs,
              "cluster: the logs hold no password, token or cluster secret")
    except Exception as e:
        check(False, f"cluster: the checks ran to the end ({type(e).__name__}: {e})")
    finally:
        if client is not None:
            client.close()
        compose(project, files, env_file, "down", "-v", "--remove-orphans", capture=True)
        shutil.rmtree(work, ignore_errors=True)
    return built


def docker_checks(remove_image: bool, port: int | None, jobs: int, cluster_only: bool = False) -> None:
    work = Path(tempfile.mkdtemp(prefix="oswx-collab-rust-deploy-"))
    port = port or free_port()
    variants = [("sqlite", [BASE], False), ("postgres", [BASE, POSTGRES], True),
                ("postgres-s3", [BASE, POSTGRES, S3], True)]
    built = False
    try:
        for name, files, postgres in [] if cluster_only else variants:
            project = f"oswx-deploy-check-{name}"
            env_file = work / f"{name}.env"
            base = f"http://127.0.0.1:{port}"
            env_file.write_text("\n".join([
                f"PUBLIC_URL={base}", f"HOST_PORT={port}", f"POSTGRES_PASSWORD={secrets.token_hex(16)}",
                f"S3_ACCESS_KEY=GK{secrets.token_hex(16)}", f"S3_SECRET_KEY={secrets.token_hex(32)}",
                f"GARAGE_RPC_SECRET={secrets.token_hex(32)}", f"CARGO_BUILD_JOBS={jobs}", ""]), encoding="utf-8")
            print(f"\n--- {name} ({' + '.join(Path(f).name for f in files)}) on 127.0.0.1:{port}", flush=True)
            args = ["up", "-d"] + ([] if built else ["--build"])
            try:
                r = compose(project, files, env_file, *args)
                built = built or r.returncode == 0
                check(r.returncode == 0, f"{name}: `docker compose up` works")
                if r.returncode:
                    continue
                healthy = wait_healthy(base, project, files, env_file)
                check(healthy, f"{name}: the server container becomes healthy (the image's HEALTHCHECK)")
                if not healthy:
                    print(compose(project, files, env_file, "logs", "--tail", "60", capture=True).stdout)
                    continue
                use_the_server(base, port, project, files, env_file, postgres)
            except Exception as e:  # one variant's surprise must not stop the others
                check(False, f"{name}: the checks ran to the end ({type(e).__name__}: {e})")
            finally:
                compose(project, files, env_file, "down", "-v", "--remove-orphans", capture=True)
        built = cluster_checks(port, jobs, built)
        size = subprocess.run(["docker", "image", "inspect", IMAGE, "--format", "{{.Size}}"], text=True,
                              capture_output=True).stdout.strip()
        if size:
            print(f"image {IMAGE}: {int(size) / 1e6:.0f} MB")
    finally:
        shutil.rmtree(work, ignore_errors=True)
        if remove_image:
            subprocess.run(["docker", "image", "rm", IMAGE], capture_output=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--docker", action="store_true", help="build and run each Compose variant")
    parser.add_argument("--cluster-only", action="store_true", help="with --docker: only the cluster file")
    parser.add_argument("--port", type=int, help="the port of 127.0.0.1 to publish on (default: a free one)")
    parser.add_argument("--remove-image", action="store_true", help="remove the built image afterwards")
    parser.add_argument("--jobs", type=int, default=2, help="parallel compiler jobs for the image build")
    args = parser.parse_args()
    if args.cluster_only and not args.docker:
        parser.error("--cluster-only goes with --docker")
    static_checks()
    cluster_static_checks()
    if args.docker and not failures:
        docker_checks(args.remove_image, args.port, args.jobs, args.cluster_only)
    print("\nRESULT:", "PASS" if not failures else f"FAIL ({len(failures)}): {failures}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
