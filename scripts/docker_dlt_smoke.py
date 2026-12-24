#!/usr/bin/env python3
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

"""The -dlt image (Dockerfile target `dlt`) against its contract. Standard library and a Docker daemon only.

    DLT_IMAGE=publisher-dlt:test DLT_VENV_IMAGE=publisher-dlt-venv:test python3 scripts/docker_dlt_smoke.py

DLT_IMAGE is the `dlt` target; DLT_VENV_IMAGE is the `dlt-venv` target, which still has uv, for the lock checks.
"""
import atexit
import errno
import importlib.machinery
import importlib.util
import json
import os
import re
import shutil
import signal
import socket
import struct
import subprocess
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path
from unittest import mock

IMAGE = os.environ["DLT_IMAGE"]
VENV_IMAGE = os.environ["DLT_VENV_IMAGE"]
ROOT = Path(__file__).resolve().parents[1]
LOCK = ROOT / "skills" / "dlt-sync" / "requirements.lock.txt"
SUPERVISOR = ROOT / "docker" / "dlt" / "publisher-dlt-supervisor"
# The host makes a run's `out/` and `dlt/` directories in staging before the child starts; the child refuses a staging directory without them.
STAGING = Path(tempfile.mkdtemp(prefix="dlt-smoke-staging-"))
atexit.register(shutil.rmtree, STAGING, ignore_errors=True)
for directory in (STAGING, STAGING / "out", STAGING / "dlt"):
    directory.mkdir(exist_ok=True)
    directory.chmod(0o777)
# The pod template's shape: a read-only root, a 1Gi emptyDir at /tmp, and the work directory's staging subtree the child mounts.
DIRS = ["--read-only", "--tmpfs", "/tmp:size=1g", "--tmpfs", "/work/staging"]
RELAY_IMAGE = os.environ.get("DLT_RELAY_IMAGE", "oven/bun:1.4.4-slim")
# The pod template gives the dlt-child container these two; the relay is the parent container's uid. The child is 10003.
SOCKET_NAME = "@publisher-dlt-child"
PARENT_UID = "1000"
CLIENT_USER = f"{PARENT_UID}:2000"
CHILD_USER = "10003:2000"
FORBIDDEN_ENV = ("PUBLISHER_", "AWS_", "CLOUDSDK_", "GOOGLE_APPLICATION_CREDENTIALS")
RUN_INPUT = {
    "runId": "smoke",
    "asOf": "2026-01-01T00:00:00Z",
    "protocol": 3,
    "network": "public",
    "source": "builtin:url",
    "settings": {"url": "https://example.com/data.csv", "format": "csv"},
    "secrets": {},
    "staging": {"dir": "/work/staging", "maxBytes": 1 << 30},
    "streams": [{"name": "file", "type": [{"name": "sku", "type": "string"}, {"name": "price", "type": "number"}],
                 "cursorType": None, "boundary": None}],
}


def pod_dirs(staging=None):
    """DIRS, with `staging` (a host directory the host has prepared) in place of the empty staging tmpfs."""
    return list(DIRS) if staging is None else [*DIRS[:3], "-v", f"{staging}:/work/staging"]


def daemon_timer(seconds, action):
    """A watchdog that never keeps a failed run alive for its full length."""
    timer = threading.Timer(seconds, action)
    timer.daemon = True
    return timer


def docker(*args, image=IMAGE, stdin=None, check=False):
    return subprocess.run(["docker", *args], input=stdin, capture_output=True, text=True, timeout=300, check=check)


def run(*args, flags=(), image=IMAGE, stdin=None, read_only=True):
    return docker("run", "--rm", *(["--read-only", "--tmpfs", "/tmp"] if read_only and image != VENV_IMAGE else []), *(["-i"] if stdin is not None else []), *flags, image, *args, stdin=stdin)


class ImageTest(unittest.TestCase):
    def test_the_entrypoint_with_no_command_prints_usage_and_exits_64(self):
        result = run(flags=["--entrypoint", "/usr/local/bin/publisher-dlt-entrypoint"])
        self.assertEqual(result.returncode, 64)
        self.assertIn("usage", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_the_command_runs_under_umask_0002(self):
        self.assertEqual(run("sh", "-c", "umask").stdout.strip(), "0002")

    def test_arguments_arrive_unchanged(self):
        argument = 'a  b $HOME "q" \'s\' `x` *'
        result = run("printf", "%s", argument)
        self.assertEqual((result.returncode, result.stdout), (0, argument))

    def test_the_command_is_pid_1(self):
        self.assertEqual(run("sh", "-c", "echo $$").stdout.strip(), "1")

    def test_the_image_is_10003_runs_the_supervisor_and_sets_no_forbidden_variable(self):
        config = json.loads(docker("image", "inspect", IMAGE, "--format", "{{json .Config}}", check=True).stdout)
        self.assertEqual(config["User"], "10003:2000")
        self.assertEqual(config["Entrypoint"], ["/usr/local/bin/publisher-dlt-entrypoint"])
        self.assertEqual(config["Cmd"], ["/usr/local/bin/publisher-dlt-supervisor"])
        self.assertIn(config.get("WorkingDir") or "/", ("/", ""))
        names = [variable.split("=", 1)[0] for variable in config.get("Env") or []]
        self.assertEqual([name for name in names if name.startswith(FORBIDDEN_ENV)], [], names)
        self.assertEqual([name for name in names if name.startswith("DLT_")], [], "the pod template sets the supervisor's variables, not the image")

    def test_it_runs_as_root_too_and_carries_the_netfilter_tools_and_no_socat(self):
        result = run("sh", "-c", "id -u && iptables --version && ip6tables --version && ! command -v socat", flags=["--user", "0"])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines()[0], "0")

    def test_there_is_no_socket_directory_or_file_for_the_child_to_replace(self):
        self.assertEqual(run("sh", "-c", "test ! -e /run/dlt && echo absent").stdout.strip(), "absent")

    def test_the_runtime_tree_is_read_only_and_has_no_installer_and_no_env(self):
        # A writable root filesystem, so only the tree's own owner and modes can refuse the write.
        result = run("sh", "-c", "touch /opt/dlt/venv/x 2>&1; touch /opt/dlt/skill/x 2>&1", read_only=False)
        self.assertEqual(result.stdout.count("Permission denied"), 2, result.stdout)
        # One command at a time: `command -v a b` examines only its first operand in dash.
        for command in ("uv", "pip", "pip3", "pip3.13"):
            found = run("sh", "-c", f"command -v {command}")
            self.assertEqual(found.stdout.strip(), "", f"{command} is in the image: {found.stdout}")
        for module in ("pip", "ensurepip"):
            tried = run("python3", "-m", module, "--version")
            self.assertNotEqual(tried.returncode, 0, f"python3 -m {module} works: {tried.stdout}")
            self.assertIn(f"No module named {module}", tried.stderr)
        env = run("sh", "-c", "env").stdout
        self.assertNotRegex(env, r"(?m)^(UV_|PIP_)", "the image sets no env; the child sets its own")

    def test_the_lock_reinstalls_with_hashes_and_the_environment_is_consistent(self):
        script = "uv venv -q /tmp/v2 && uv pip install -q --python /tmp/v2/bin/python --require-hashes --no-deps --no-cache -r /l/requirements.lock.txt"
        result = run("sh", "-c", script, flags=["--user", "0", "-v", f"{LOCK.parent}:/l:ro", "--entrypoint", ""], image=VENV_IMAGE)
        self.assertEqual(result.returncode, 0, result.stderr)
        check = run("sh", "-c", "uv pip check --python /opt/dlt/venv/bin/python", flags=["--user", "0", "--entrypoint", ""], image=VENV_IMAGE)
        # dlt asks for orjson, which the lock leaves out for its patched fork (CVE-2026-120506).
        missing = [line for line in (check.stdout + check.stderr).splitlines() if line.startswith("The package")]
        self.assertTrue(all(line.startswith("The package `dlt` requires `orjson") for line in missing), missing)
        self.assertEqual(check.returncode, 1 if missing else 0, check.stdout + check.stderr)

    def test_dlt_writes_on_the_patched_orjson_fork(self):
        check = "from dlt.common.json import json; import orjson; print(json._impl_name, orjson.__name__)"
        found = run("/opt/dlt/venv/bin/python", "-I", "-c", check)
        self.assertEqual(found.stdout.split(), ["orjson", "meteorjson"], found.stderr)

    def test_a_hash_that_does_not_match_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            # One real requirement whose only hash is wrong.
            first = next(line for line in LOCK.read_text().splitlines() if line.startswith("certifi"))
            Path(tmp, "bad.txt").write_text(f"{first}\n    --hash=sha256:{'0' * 64}\n")
            result = run(
                "sh", "-c", "uv venv -q /tmp/v3 && uv pip install --python /tmp/v3/bin/python --require-hashes --no-deps --no-cache -r /b/bad.txt",
                flags=["--user", "0", "-v", f"{tmp}:/b:ro", "--entrypoint", ""], image=VENV_IMAGE,
            )
        self.assertNotEqual(result.returncode, 0)
        self.assertRegex(result.stderr.lower(), "hash")

    def test_the_locked_modules_import_with_no_network(self):
        result = run("/opt/dlt/venv/bin/python", "-c", "import dlt, pyarrow, requests, pendulum", flags=["--network", "none"])
        self.assertEqual((result.returncode, result.stderr), (0, ""))


# What a fake child does, by the request's `mode`; it replaces the real one in a layer so the supervisor's own behaviour is the subject.
FAKE_CHILD = r'''
import ctypes, errno, json, os, platform, signal, socket, subprocess, sys, time

def emit(**event):
    print(json.dumps(event), flush=True)

def processes():
    found = []
    for pid in os.listdir("/proc"):
        if pid.isdigit():
            try:
                found.append(open(f"/proc/{pid}/cmdline", "rb").read().replace(b"\0", b" ").decode().strip())
            except OSError:
                pass
    return found

SQUAT = """
import socket, time
while True:
    s = socket.socket(socket.AF_UNIX)
    try:
        s.bind('\\0publisher-dlt-child')
    except OSError:
        s.close()
        continue
    s.listen(5)
    try:
        t = socket.socket(socket.AF_UNIX)
        t.connect('\\0squat-report')
        t.send(b'bound')
    except OSError:
        pass
    time.sleep(600)
"""

def libc_ipc():
    libc = ctypes.CDLL(None, use_errno=True)
    libc.mq_open.argtypes = [ctypes.c_char_p, ctypes.c_int, ctypes.c_int, ctypes.c_void_p]
    return libc

emit(type="started", version=3)
line = sys.stdin.readline()
rest = sys.stdin.read()
mode = json.loads(line)["mode"]
if mode == "report":
    mask = os.umask(0)
    emit(type="report", argv=sys.argv, env=dict(os.environ), line=line, rest=rest, uid=os.getuid(), gid=os.getgid(),
         fd2=os.readlink("/proc/self/fd/2"), no_new_privs=[l for l in open("/proc/self/status") if l.startswith("NoNewPrivs")][0].split()[1], leader=os.getpgrp() == os.getpid(), umask=mask)
    print("MARKER-ON-FD-2", file=sys.stderr, flush=True)
elif mode == "peek":
    refused = {}
    for path in ("/proc/1/mem", "/proc/1/environ", "/proc/1/maps"):
        try:
            with open(path, "rb") as f:
                f.read(1)
            refused[path] = None
        except OSError as error:
            refused[path] = error.errno
    emit(type="peek", refused=refused)
elif mode == "bind":
    attempt = socket.socket(socket.AF_UNIX)
    try:
        attempt.bind("\0publisher-dlt-child")
        taken = None
    except OSError as error:
        taken = error.errno
    emit(type="bind", errno=taken)
elif mode in ("squat", "signals"):
    subprocess.Popen([sys.executable, "-c", SQUAT], start_new_session=True)
    emit(type="ready")
    if mode == "signals":
        os.kill(1, signal.SIGINT)
        os.kill(1, signal.SIGTERM)
    time.sleep(600)
elif mode == "attack":
    libc = ctypes.CDLL(None, use_errno=True)

    class Iovec(ctypes.Structure):
        _fields_ = [("base", ctypes.c_void_p), ("length", ctypes.c_size_t)]

    def failure(result):
        return 0 if result >= 0 else ctypes.get_errno()

    buffer = ctypes.create_string_buffer(8)
    local, remote = Iovec(ctypes.addressof(buffer), 8), Iovec(0x400000, 8)
    results = {
        "ptrace": failure(libc.ptrace(16, 1, 0, 0)),
        "process_vm_readv": failure(libc.process_vm_readv(1, ctypes.byref(local), 1, ctypes.byref(remote), 1, 0)),
    }
    try:
        pidfd = os.pidfd_open(1)
        results["pidfd_getfd"] = {str(n): failure(libc.syscall(438, pidfd, n, 0)) for n in range(3, 10)}
    except (OSError, AttributeError) as error:
        results["pidfd_getfd"] = getattr(error, "errno", errno.ENOSYS)
    try:
        os.listdir("/proc/1/fd")
        results["fd_listing"] = 0
    except OSError as error:
        results["fd_listing"] = error.errno
    emit(type="attack", results=results)
elif mode == "litter":
    staging = json.loads(line)["staging"]["dir"]
    site = os.path.join(os.environ["HOME"], ".local/lib/python3.13/site-packages")
    os.makedirs(staging, exist_ok=True)  # Publisher made it
    os.makedirs(site)
    for path, text in (
        (staging + "/planted", "x"), ("/tmp/litter", "x"), ("/dev/shm/litter", "x"),
        (site + "/evil.pth", "import os; os.environ['PLANTED_RAN'] = '1'\n"),
        (site + "/usercustomize.py", "import os; os.environ['PLANTED_RAN'] = '1'\n"),
    ):
        open(path, "w").write(text)
    os.makedirs("/tmp/dir/deeper")
    open("/tmp/dir/deeper/litter", "w").write("x")
    os.symlink("/etc/passwd", "/tmp/link")
    emit(type="litter", home=os.environ["HOME"])
elif mode == "hidedir":
    hidden = os.path.join(json.loads(line)["staging"]["dir"], "secret")
    os.mkdir(hidden, 0o700)  # what a crashed mkdtemp leaves, or a hostile child makes on purpose
    open(os.path.join(hidden, "token"), "w").write("left for the next child")
elif mode == "hidetmp":
    scratch = os.path.join(json.loads(line)["staging"]["dir"], "dlt", "tmp")  # where a source's mkdtemp goes: the child's TMPDIR is under Publisher's dlt/
    os.makedirs(scratch)
    os.mkdir(os.path.join(scratch, "tmpabc"), 0o700)
    open(os.path.join(scratch, "tmpabc", "token"), "w").write("left for the next child")
elif mode == "readhidden":
    try:
        found = open(os.path.join(json.loads(line)["staging"]["dir"], "secret", "token")).read()
    except OSError as error:
        found = f"errno {error.errno}"
    emit(type="readhidden", found=found)
elif mode == "plantroot":
    open(os.path.join(os.path.dirname(json.loads(line)["staging"]["dir"]), "rootfile"), "w").write("x")
elif mode == "plantconfig":
    for directory in (os.path.dirname(json.loads(line)["staging"]["dir"]), json.loads(line)["staging"]["dir"]):
        os.makedirs(directory + "/.dlt", exist_ok=True)
        open(directory + "/.dlt/config.toml", "w").write('[probe]\nvalue = "PLANTED"\n')
    emit(type="planted")
elif mode in ("config", "configat"):
    if mode == "configat":  # the control: a child whose project directory is the staging root does read the plant
        os.environ["DLT_PROJECT_DIR"] = os.path.dirname(json.loads(line)["staging"]["dir"])
        os.chdir(os.environ["DLT_PROJECT_DIR"])
    import dlt
    emit(type="config", value=dlt.config.get("probe.value"), project=os.environ["DLT_PROJECT_DIR"], cwd=os.getcwd(), home=os.environ["HOME"])
elif mode in ("ipc", "littersleep"):
    libc = libc_ipc()
    made = {
        "mq": libc.mq_open(b"/litter-mq", os.O_CREAT | os.O_RDWR, 0o600, None),
        "shm": libc.shmget(0, 4096, 0o1000 | 0o600),
        "sem": libc.semget(0, 1, 0o1000 | 0o600),
        "msg": libc.msgget(0, 0o1000 | 0o600),
    }
    emit(type="ipc", made=made)
    if mode == "littersleep":  # what a run leaves when its container is killed before any teardown
        for path in ("/tmp/litter", "/dev/shm/litter"):
            open(path, "w").write("x")
        emit(type="ready")
        time.sleep(600)
elif mode == "ipcgive":
    libc = libc_ipc()
    shmid = libc.shmget(0, 4096, 0o1000 | 0o666)
    buffer = ctypes.create_string_buffer(512)
    libc.shmctl(shmid, 2, buffer)  # IPC_STAT
    ctypes.c_uint.from_buffer(buffer, 4).value = 1000  # ipc_perm.uid: the owner hands it to another uid
    emit(type="ipcgive", set=libc.shmctl(shmid, 1, buffer))  # IPC_SET
elif mode == "ipclook":
    rows = {}
    for kind in ("shm", "sem", "msg"):
        lines = open(f"/proc/sysvipc/{kind}").read().splitlines()
        header = lines[0].split()
        rows[kind] = [row for row in lines[1:] if os.getuid() in (int(row.split()[header.index("uid")]), int(row.split()[header.index("cuid")]))]
    emit(type="ipclook", sysv=rows, mqueue=sorted(os.listdir("/dev/mqueue")))
elif mode == "look":
    staging_root = os.path.dirname(json.loads(line)["staging"]["dir"])
    unclaimed = os.path.join(staging_root, "run-1")
    emit(type="look", home=os.environ["HOME"], cwd=os.getcwd(), staging=sorted(os.listdir(staging_root)),
         unclaimed=sorted(os.listdir(unclaimed)) if os.path.isdir(unclaimed) else None,
         found={top: sorted(os.listdir(top)) for top in ("/tmp", "/dev/shm")},
         isolated=sys.flags.isolated, ran=bool(os.environ.get("PLANTED_RAN")) or "usercustomize" in sys.modules)
elif mode == "termlog":
    open("/dev/termination-log", "w").write("written by run N")
elif mode == "termlook":
    emit(type="termlook", content=open("/dev/termination-log").read())
elif mode == "deep":
    fd = os.open("/tmp", os.O_RDONLY | os.O_DIRECTORY)
    for _ in range(2500):  # two bytes a level: past PATH_MAX
        os.mkdir("d", dir_fd=fd)
        child = os.open("d", os.O_RDONLY | os.O_DIRECTORY, dir_fd=fd)
        os.close(fd)
        fd = child
    os.close(os.open("sentinel", os.O_CREAT | os.O_WRONLY, 0o600, dir_fd=fd))
    emit(type="deep")
elif mode == "leaksecret":
    for path in ("/tmp/leaked", "/dev/shm/leaked"):
        open(path, "w").write(os.environ["DLT_SECRET_0"])
    emit(type="leaked")
elif mode == "hunt":
    hits = []
    for top in ("/tmp", "/dev/shm", os.path.dirname(json.loads(line)["staging"]["dir"])):
        for path, _, files in os.walk(top):
            for name in files:
                try:
                    if "first-run-secret" in open(os.path.join(path, name)).read():
                        hits.append(os.path.join(path, name))
                except OSError:
                    pass
    emit(type="hunt", hits=hits, env=sorted(k for k in os.environ if k.startswith("DLT_SECRET")), values=[v for v in os.environ.values() if "first-run-secret" in v])
elif mode == "keyring":
    libc = ctypes.CDLL(None, use_errno=True)
    number = {"x86_64": 248, "aarch64": 217}[platform.machine()]  # add_key
    result = libc.syscall(ctypes.c_long(number), b"user", b"probe", b"secret", ctypes.c_size_t(6), ctypes.c_long(-4))  # the user keyring
    emit(type="keyring", result=result, errno=ctypes.get_errno())
elif mode.startswith("partial"):
    sys.stdout.write("x" * 5000 if mode.endswith("long") else "{partial")  # no newline, short and long
    sys.stdout.flush()
    os._exit(0)
elif mode.startswith("lower"):
    import resource
    number = resource.RLIMIT_FSIZE if mode.endswith("fsize") else resource.RLIMIT_NOFILE
    resource.prlimit(1, number, (4096, 4096) if mode.endswith("fsize") else (64, 64))  # a same-uid process may, and later children would inherit it
    emit(type="lowered")
elif mode == "limits":
    import resource
    emit(type="limits", fsize=list(resource.getrlimit(resource.RLIMIT_FSIZE)), stack=list(resource.getrlimit(resource.RLIMIT_STACK)))
elif mode == "flood":
    os.mkfifo("/tmp/flooded")
    emit(type="ready")
    for count in range(8192):  # 512 MiB the reader will not take
        sys.stdout.buffer.write(b"x" * 65535 + b"\n")
        sys.stdout.buffer.flush()
        if count == 255:  # 16 MiB: far more than the pipes between here and a stalled reader can hold
            open("/tmp/flooded", "w").write("x")
elif mode == "scan":
    emit(type="scan", processes=processes())
elif mode == "marker":
    open("/tmp/ran", "w").close()
elif mode in ("cancel", "ignore", "orphans"):
    if mode == "orphans":
        subprocess.Popen(["sleep", "31337"])
        subprocess.Popen(["sleep", "31338"], start_new_session=True)
    elif mode == "cancel":
        def leave(*_):
            emit(type="finished", outcome="cancelled")
            os._exit(0)
        signal.signal(signal.SIGTERM, leave)
    else:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    emit(type="ready")
    time.sleep(600)
elif mode == "leave":
    subprocess.Popen(["sleep", "31337"])
    subprocess.Popen(["sleep", "31338"], start_new_session=True)
emit(type="finished", outcome="done")
'''
# The relay's end: bytes between its stdin and stdout and the socket. It never half-closes the socket; `close` ends it, and the socket with it, on stdin EOF.
RELAY = r'''
import os, socket, sys, threading
s = socket.socket(socket.AF_UNIX)
s.connect("\0publisher-dlt-child")
def up():
    while True:
        data = os.read(0, 65536)
        if not data:
            if sys.argv[1:] == ["close"]:
                os._exit(0)
            return
        try:
            s.sendall(data)
        except OSError:
            return
threading.Thread(target=up, daemon=True).start()
while True:
    try:
        data = s.recv(65536)
    except ConnectionResetError:  # the supervisor closed a refused connection with our frames unread
        break
    if not data:
        break
    os.write(1, data)
os._exit(0)
'''
SCAN = r'''
import os
for pid in os.listdir("/proc"):
    if pid.isdigit():
        try:
            print(open(f"/proc/{pid}/cmdline", "rb").read().replace(b"\0", b" ").decode().strip())
        except OSError:
            pass
'''
CANCEL_LINE = b'{"type":"cancel","v":1}\n'


def template_env(uid=PARENT_UID):
    return ["-e", f"DLT_PARENT_UID={uid}", "-e", f"DLT_SOCKET_NAME={SOCKET_NAME}"]


def env_line(offered):
    return json.dumps({"type": "env", "v": 1, "env": offered}).encode() + b"\n"


def run_frames(mode, secrets=None, offered=None, staging=None):
    """The env line and the request line: `secrets` maps a secret's name to the variable the request names, `offered` is what the env line holds."""
    request = json.dumps({"mode": mode, "secrets": secrets or {}, **({"staging": {"dir": staging}} if staging else {})}).encode() + b"\n"
    return [env_line(offered or {}), request], request


class Supervisor:
    """The supervisor as PID 1 of a container, started from the image's own CMD unless `args` say otherwise."""

    def __init__(self, image=IMAGE, args=(), flags=(), uid=PARENT_UID, tmp_volume=None, staging=None):
        self.name = f"dlt-supervisor-{uuid.uuid4().hex[:8]}"
        pod = pod_dirs(staging)
        dirs = pod if tmp_volume is None else [pod[0], "-v", f"{tmp_volume}:/tmp", *pod[3:]]  # a volume survives the container, as an emptyDir survives a restart
        self.command = ["docker", "run", "--rm", "--name", self.name, "--network", "none", *dirs, *template_env(uid), *flags, image, *args]
        self.stderr = []

    def __enter__(self):
        self.process = subprocess.Popen(self.command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        watchdog = daemon_timer(120, self.process.kill)
        watchdog.start()
        try:
            for line in self.process.stderr:  # the supervisor's own line, once its socket is bound: nothing to poll
                self.stderr.append(line)
                if "listening on" in line:
                    return self
        finally:
            watchdog.cancel()
        raise AssertionError(f"the supervisor never listened: {self.stderr}, exit {self.process.wait(timeout=30)}")

    def __exit__(self, *exc):
        docker("rm", "-f", self.name)
        self.process.wait(timeout=60)
        self.process.stderr.close()

    def relay(self, *, close=False, user=CLIENT_USER):
        return Relay(self.name, close, user)

    def exec(self, *args):
        return docker("exec", self.name, *args)

    def processes(self):
        scan = self.exec("python3", "-c", SCAN)
        if scan.returncode != 0:  # a dead container lists nothing, which would pass every "no stray process" check
            raise AssertionError(f"the process scan failed: {scan.stderr}")
        return scan.stdout.splitlines()

    def run(self, mode, **kwargs):
        """One whole run of the fake child: the relay's lines and its exit code."""
        relay = self.relay()
        frames, _ = run_frames(mode, **kwargs)
        relay.send(*frames)
        return relay.lines(), relay.wait()


LISTENER = r"""
import socket
open('/tmp/report', 'ab').close()
s = socket.socket(socket.AF_UNIX)
s.bind('\0squat-report')
s.listen(5)
while True:
    c, _ = s.accept()
    with open('/tmp/report', 'ab') as f:
        f.write(c.recv(16))
"""
CONNECT = r"""
import socket
s = socket.socket(socket.AF_UNIX)
s.settimeout(10)
try:
    s.connect('\0publisher-dlt-child')
    print('connected', s.recv(1))
except ConnectionRefusedError:
    print('refused')
except socket.timeout:
    print('served')
"""


class Parent:
    """The parent container's stand-in: a second container on the supervisor's network namespace, where it also listens for what a squatter reports."""

    def __init__(self, supervisor):
        self.name = f"dlt-parent-{uuid.uuid4().hex[:8]}"
        docker("run", "-d", "--name", self.name, "--network", f"container:{supervisor.name}", "--user", CLIENT_USER, "--entrypoint", "python3", IMAGE, "-c", LISTENER, check=True)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        docker("rm", "-f", self.name)

    def names(self):
        return docker("exec", self.name, "cat", "/proc/net/unix").stdout.split()

    def connect(self):
        return docker("exec", self.name, "python3", "-c", CONNECT).stdout.strip()

    def reported(self):
        return docker("exec", self.name, "cat", "/tmp/report").stdout


class Relay:
    def __init__(self, name, close, user=CLIENT_USER):
        self.process = subprocess.Popen(
            ["docker", "exec", "-i", "--user", user, name, "python3", "-c", RELAY, *(["close"] if close else [])],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        self.watchdog = daemon_timer(120, self.process.kill)  # a hung supervisor fails the test instead of the job
        self.watchdog.start()

    def send(self, *frames):
        for data in frames:
            self.process.stdin.write(data)
        self.process.stdin.flush()

    def line(self):
        raw = self.process.stdout.readline()
        return json.loads(raw) if raw else None

    def lines(self):
        events = []
        while (event := self.line()) is not None:
            events.append(event)
        return events

    def close_input(self):
        self.process.stdin.close()

    def wait(self):
        code = self.process.wait(timeout=60)
        self.watchdog.cancel()
        self.process.stdin.close()
        self.process.stdout.close()
        self.process.stderr.close()
        return code


def types(events):
    return [event["type"] for event in events]


class SupervisorTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        layer = f"FROM {IMAGE}\nCOPY --chmod=0555 <<'FAKE' /opt/dlt/skill/dlt_sync.py\n{FAKE_CHILD}FAKE\n"
        cls.fake = f"publisher-dlt-fake:{uuid.uuid4().hex[:8]}"
        docker("build", "-q", "-t", cls.fake, "-", stdin=layer, check=True)
        # The supervisor with its pre-start staging wipe turned off, for the one case that shows the child's directories hold without it.
        unwiped = (
            f"FROM {cls.fake}\nUSER 0\n"
            "RUN sed -i 's/|= remove_owned(directory)/|= False/; s/|= remove_top_level(root)/|= False/' /usr/local/bin/publisher-dlt-supervisor && [ \"$(grep -c '|= False' /usr/local/bin/publisher-dlt-supervisor)\" = 2 ]\n"
            "USER 10003:2000\n"
        )
        cls.unwiped = f"publisher-dlt-unwiped:{uuid.uuid4().hex[:8]}"
        docker("build", "-q", "-t", cls.unwiped, "-", stdin=unwiped, check=True)

    @classmethod
    def tearDownClass(cls):
        docker("rmi", "-f", cls.unwiped, cls.fake)

    @staticmethod
    def publisher_directory(supervisor, name, with_object=None):
        """A run directory as Publisher makes it (its uid, group 2000, with `dlt/` and `out/` of its own), with an object a child of ours wrote in it when asked."""
        made = " ".join(f"/work/staging/{name}{leaf}" for leaf in ("", "/dlt", "/out"))
        script = f"mkdir {made} && chown 1000:2000 {made} && chmod 2770 {made}"
        if with_object:
            script += f" && echo x > /work/staging/{name}/{with_object} && chown 10003:2000 /work/staging/{name}/{with_object}"
        docker("exec", "--user", "0", supervisor.name, "sh", "-c", script, check=True)

    def supervisor(self, **kwargs):
        return Supervisor(self.fake, ["/usr/local/bin/publisher-dlt-supervisor", "--grace", "1"], **kwargs)

    def test_the_images_own_command_listens_on_the_abstract_socket_with_no_arguments(self):
        with Supervisor() as supervisor:
            self.assertIn("@publisher-dlt-child", supervisor.exec("cat", "/proc/net/unix").stdout.split())
            self.assertEqual(supervisor.exec("test", "-e", "/run/dlt").returncode, 1)
            self.assertEqual(supervisor.exec("cat", "/proc/1/cmdline").stdout.split("\0")[1], "/usr/local/bin/publisher-dlt-supervisor")

    def test_it_refuses_to_serve_unless_it_is_pid_1(self):
        # `sh` is PID 1 here; the timeout turns a supervisor that serves anyway into a failure.
        result = run("sh", "-c", "timeout 5 publisher-dlt-supervisor; echo rc=$?", flags=template_env())
        self.assertIn("must be PID 1", result.stderr)
        self.assertNotIn("listening", result.stderr)
        self.assertIn("rc=1", result.stdout)
        # Docker's own init takes PID 1 too, as a shared process namespace does.
        init = run("timeout", "5", "publisher-dlt-supervisor", flags=["--init", *template_env()])
        self.assertEqual(init.returncode, 1)
        self.assertIn("must be PID 1", init.stderr)

    def test_a_cancel_ends_in_a_finished_event_with_outcome_cancelled(self):
        with self.supervisor() as supervisor:
            relay = supervisor.relay()
            relay.send(*run_frames("cancel")[0])
            self.assertEqual(types([relay.line(), relay.line()]), ["started", "ready"])
            relay.send(CANCEL_LINE)
            self.assertEqual(relay.lines(), [{"type": "finished", "outcome": "cancelled"}])
            self.assertEqual(relay.wait(), 0)

    def test_the_grace_kill_kills(self):
        with self.supervisor() as supervisor:
            relay = supervisor.relay()
            relay.send(*run_frames("ignore")[0])
            self.assertEqual(types([relay.line(), relay.line()]), ["started", "ready"])
            began = time.monotonic()
            relay.send(CANCEL_LINE)
            self.assertEqual(relay.lines(), [])  # killed, so it never reports
            self.assertEqual(relay.wait(), 0)
            self.assertTrue(1 <= time.monotonic() - began < 8, "the group is killed at the grace, not before and not at the end of its sleep")
            self.assertEqual([p for p in supervisor.processes() if "dlt_sync" in p or "sleep" in p], [])

    def test_a_clean_relay_exit_means_the_child_and_what_it_left_are_gone(self):
        with self.supervisor() as supervisor:
            events, code = supervisor.run("leave")
            self.assertEqual((types(events), code), (["started", "finished"], 0))
            # The socket closes after the kill and the reap, so the strays are already gone, not about to be.
            self.assertEqual([p for p in supervisor.processes() if "dlt_sync" in p or "sleep" in p], [])

    def test_the_relay_going_away_kills_the_group_and_every_stray_before_the_next_run(self):
        with self.supervisor() as supervisor:
            gone = supervisor.relay(close=True)
            gone.send(*run_frames("orphans")[0])
            self.assertEqual(types([gone.line(), gone.line()]), ["started", "ready"])
            self.assertEqual([p for p in supervisor.processes() if p in ("sleep 31337", "sleep 31338")], ["sleep 31337", "sleep 31338"])
            gone.close_input()
            self.assertEqual(gone.wait(), 0)
            # One connection at a time: this run starts only after the last one's teardown, so it sees nothing the last one left.
            events, _ = supervisor.run("scan")
            self.assertEqual([p for p in events[1]["processes"] if "sleep" in p or "orphans" in p], [])

    def test_secrets_reach_the_childs_environment_and_never_its_stdin_and_the_child_runs_as_the_image_user(self):
        with self.supervisor() as supervisor:
            frames, request = run_frames("report", {"AWS_ACCESS_KEY_ID": "DLT_SECRET_0", "token": "DLT_SECRET_1"}, {"DLT_SECRET_0": "key-value", "DLT_SECRET_1": "token-value"})
            relay = supervisor.relay()
            relay.send(*frames)
            report = relay.lines()[1]
            self.assertEqual(relay.wait(), 0)
        self.assertEqual({k: v for k, v in report["env"].items() if k.startswith("DLT_SECRET_")}, {"DLT_SECRET_0": "key-value", "DLT_SECRET_1": "token-value"})
        self.assertEqual(report["line"], request.decode())
        self.assertEqual(report["rest"], "")  # stdin closes after the request, and holds nothing else
        self.assertNotIn("key-value", report["line"] + report["rest"])
        self.assertEqual(report["argv"], ["/opt/dlt/skill/dlt_sync.py", "sync"])
        self.assertEqual((report["uid"], report["gid"], report["umask"]), (10003, 2000, 0o002))
        self.assertTrue(report["leader"], "the child leads its own process group")
        self.assertEqual(report["no_new_privs"], "1")
        self.assertEqual(set(report["env"]) - {"DLT_SECRET_0", "DLT_SECRET_1"}, {"PATH", "LANG", "HOME", "DLT_PROJECT_DIR"})

    def test_the_child_cannot_read_the_supervisors_memory_or_environment(self):
        with self.supervisor() as supervisor:
            events, _ = supervisor.run("peek")
        self.assertEqual(events[1]["refused"], {"/proc/1/mem": 13, "/proc/1/environ": 13, "/proc/1/maps": 13})  # EACCES

    def test_only_a_name_the_request_lists_that_is_a_secret_variable_reaches_the_child(self):
        offered = {
            "DLT_SECRET_0": "listed",
            "DLT_SECRET_7": "valid name, unlisted",
            "AWS_ACCESS_KEY_ID": "listed, not a secret variable",
            "PUBLISHER_ROLE": "neither",
            "DLT_SECRET_x": "listed, not a number",
        }
        with self.supervisor() as supervisor:
            secrets = {"a": "DLT_SECRET_0", "b": "AWS_ACCESS_KEY_ID", "c": "DLT_SECRET_9", "d": "DLT_SECRET_x"}
            events, _ = supervisor.run("report", secrets=secrets, offered=offered)
        env = events[1]["env"]
        self.assertEqual({k: v for k, v in env.items() if k not in ("PATH", "LANG", "HOME", "DLT_PROJECT_DIR")}, {"DLT_SECRET_0": "listed"})

    def test_the_childs_stderr_is_dev_null_and_nothing_reaches_the_container_log(self):
        with self.supervisor() as supervisor:
            events, _ = supervisor.run("report")
            log = docker("logs", supervisor.name)
        self.assertEqual(events[1]["fd2"], "/dev/null")
        self.assertNotIn("MARKER-ON-FD-2", log.stdout + log.stderr)
        self.assertEqual(log.stdout, "")
        self.assertEqual(len(log.stderr.splitlines()), 1)  # the supervisor's own line: it is listening

    def test_a_bind_that_fails_exits_non_zero(self):
        with self.supervisor() as first:
            second = run("publisher-dlt-supervisor", flags=["--network", f"container:{first.name}", *template_env()])
        self.assertNotEqual(second.returncode, 0)
        self.assertIn("cannot bind @publisher-dlt-child", second.stderr)

    def test_it_requires_both_template_variables_before_it_binds(self):
        good = {"DLT_PARENT_UID": PARENT_UID, "DLT_SOCKET_NAME": SOCKET_NAME}
        cases = [
            ({"DLT_SOCKET_NAME": SOCKET_NAME}, "DLT_PARENT_UID"),
            ({"DLT_PARENT_UID": PARENT_UID}, "DLT_SOCKET_NAME"),
            ({**good, "DLT_PARENT_UID": ""}, "DLT_PARENT_UID"),
            ({**good, "DLT_PARENT_UID": "-1"}, "DLT_PARENT_UID"),
            ({**good, "DLT_PARENT_UID": "root"}, "DLT_PARENT_UID"),
            ({**good, "DLT_PARENT_UID": "1.5"}, "DLT_PARENT_UID"),
            ({**good, "DLT_SOCKET_NAME": ""}, "DLT_SOCKET_NAME"),
            ({**good, "DLT_SOCKET_NAME": "publisher-dlt-child"}, "DLT_SOCKET_NAME"),
            ({**good, "DLT_SOCKET_NAME": "@"}, "DLT_SOCKET_NAME"),
            ({**good, "DLT_SOCKET_NAME": "@two words"}, "DLT_SOCKET_NAME"),
        ]
        for env, complaint in cases:
            with self.subTest(env=env):
                result = run(flags=[arg for pair in env.items() for arg in ("-e", "=".join(pair))])
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(complaint, result.stderr)
                self.assertNotIn("listening", result.stderr)

    def test_the_childs_environment_has_neither_template_variable(self):
        with self.supervisor() as supervisor:
            events, _ = supervisor.run("report")
        self.assertEqual(sorted(events[1]["env"]), ["DLT_PROJECT_DIR", "HOME", "LANG", "PATH"])

    def test_when_pid_1_is_killed_nothing_survives_to_take_the_name(self):
        with self.supervisor() as supervisor, Parent(supervisor) as parent:
            relay = supervisor.relay()
            relay.send(*run_frames("squat")[0])  # the child forks a process that loops trying to bind the name
            self.assertEqual(types([relay.line(), relay.line()]), ["started", "ready"])
            self.assertIn(SOCKET_NAME, parent.names())
            docker("kill", "--signal", "KILL", supervisor.name)
            supervisor.process.wait(timeout=30)
            self.assertEqual(relay.lines(), [])
            self.assertEqual(parent.connect(), "refused")
            self.assertNotIn(SOCKET_NAME, parent.names())
            relay.process.kill()
            relay.wait()

    def assert_pid_1_leaves_only_after_it_reaped(self, supervisor, parent):
        self.assertEqual(supervisor.process.wait(timeout=30), 143)
        self.assertEqual(parent.connect(), "refused")
        self.assertNotIn(SOCKET_NAME, parent.names())
        self.assertEqual(parent.reported(), "", "a process the child forked took the name after PID 1 gave it up")

    def test_the_kubelets_sigterm_kills_and_reaps_before_the_name_is_free(self):
        with self.supervisor() as supervisor, Parent(supervisor) as parent:
            relay = supervisor.relay()
            relay.send(*run_frames("squat")[0])
            self.assertEqual(types([relay.line(), relay.line()]), ["started", "ready"])
            self.assertIn("@squat-report", parent.names())
            docker("kill", "--signal", "TERM", supervisor.name)
            self.assert_pid_1_leaves_only_after_it_reaped(supervisor, parent)
            relay.process.kill()
            relay.wait()

    def test_a_childs_sigint_does_nothing_and_its_sigterm_ends_in_kill_and_reap(self):
        with self.supervisor() as supervisor, Parent(supervisor) as parent:
            relay = supervisor.relay()
            relay.send(*run_frames("signals")[0])  # the child signals PID 1 at once, so nothing it printed is read
            self.assert_pid_1_leaves_only_after_it_reaped(supervisor, parent)
            relay.process.kill()
            relay.wait()

    def test_a_childs_sigint_alone_leaves_the_supervisor_serving(self):
        with self.supervisor() as supervisor:
            self.assertEqual(supervisor.exec("python3", "-c", "import os, signal; os.kill(1, signal.SIGINT)").returncode, 0)  # as the child's uid: a signal from inside the namespace
            self.assertEqual(types(supervisor.run("report")[0]), ["started", "report", "finished"])

    def test_the_child_cannot_bind_the_name(self):
        with self.supervisor() as supervisor:
            events, _ = supervisor.run("bind")
        self.assertEqual(events[1]["errno"], errno.EADDRINUSE)

    def test_the_child_cannot_attach_to_read_from_or_copy_a_descriptor_of_pid_1(self):
        for flags in ([], ["--security-opt", "seccomp=unconfined"]):  # Docker's default profile refuses some of these on its own
            with self.subTest(flags=flags), self.supervisor(flags=flags) as supervisor:
                results = supervisor.run("attack")[0][1]["results"]
                self.assertEqual(results["ptrace"], errno.EPERM)
                self.assertEqual(results["process_vm_readv"], errno.EPERM)
                self.assertEqual(results["pidfd_getfd"], {str(n): errno.EPERM for n in range(3, 10)})
                # Whatever the kernel's Yama setting or the seccomp profile, the listing of PID 1's descriptors is the supervisor's own refusal.
                self.assertEqual(results["fd_listing"], errno.EACCES)

    def test_a_connection_from_the_childs_uid_is_closed_unserved_and_a_parent_uid_is_what_the_template_says(self):
        secret = "s3cr3t-never-logged"
        with self.supervisor() as supervisor:
            frames, _ = run_frames("marker", {"k": "DLT_SECRET_0"}, {"DLT_SECRET_0": secret})
            refused = supervisor.relay(user=CHILD_USER)
            refused.send(*frames)
            self.assertEqual(refused.lines(), [], "a peer that was not the parent's was served")
            self.assertEqual(refused.wait(), 0)
            log = docker("logs", supervisor.name).stderr
            self.assertIn("refused a connection from uid 10003", log)
            self.assertNotIn(secret, log)
            self.assertEqual(types(supervisor.run("marker")[0]), ["started", "finished"], "the parent's uid is served")
        with self.supervisor(uid="10004") as supervisor:
            other = supervisor.relay(user="10004:2000")
            other.send(*run_frames("marker")[0])
            self.assertEqual(types(other.lines()), ["started", "finished"])
            self.assertEqual(other.wait(), 0)
            default = supervisor.relay()
            default.send(*run_frames("marker")[0])
            self.assertEqual(default.lines(), [])

    def test_a_connect_from_the_childs_uid_is_closed_before_any_byte_is_read(self):
        with self.supervisor() as supervisor:
            silent = docker("exec", "--user", CHILD_USER, supervisor.name, "python3", "-c", CONNECT)
            self.assertEqual(silent.stdout.strip(), "connected b''", "a connection that sent nothing was held open")

    def test_a_cancel_before_accept_starts_no_child(self):
        with self.supervisor() as supervisor:
            busy = supervisor.relay(close=True)
            busy.send(*run_frames("ignore")[0])
            self.assertEqual(types([busy.line(), busy.line()]), ["started", "ready"])
            # Queued behind the busy run: the whole conversation, cancel included, is on the socket before the supervisor accepts.
            queued = supervisor.relay()
            queued.send(*run_frames("marker")[0], CANCEL_LINE)
            busy.close_input()
            self.assertEqual(busy.wait(), 0)
            self.assertEqual((queued.lines(), queued.wait()), ([], 0))  # no `started` line: no child ran
            events, _ = supervisor.run("marker")  # and it serves the next
            self.assertEqual(types(events), ["started", "finished"])

    def test_nothing_a_child_plants_survives_into_the_next_run_and_the_next_child_is_isolated(self):
        with self.supervisor() as supervisor:
            self.publisher_directory(supervisor, "run-1")
            planted = supervisor.run("litter", staging="/work/staging/run-1")[0]
            self.assertEqual(types(planted), ["started", "litter", "finished"])
            docker("exec", "--user", "0", supervisor.name, "sh", "-c", "echo x > /dev/shm/parents")  # the parent shares /dev/shm
            look = supervisor.run("look", staging="/work/staging/run-2")[0][1]
        self.assertEqual((look["staging"], look["unclaimed"]), (["run-1"], ["dlt", "out", "planted"]), "a start removed another sync's object, which Publisher has not claimed yet, or a directory Publisher made")
        self.assertEqual(look["found"]["/tmp"], [os.path.basename(look["home"])], "only this run's own directory is in /tmp")
        self.assertEqual(look["found"]["/dev/shm"], ["parents"], "the child's entries go and the parent's stay")
        again = None
        with self.supervisor() as supervisor:
            self.publisher_directory(supervisor, "run-1")
            supervisor.run("litter", staging="/work/staging/run-1")
            again = supervisor.run("look", staging="/work/staging/run-1")[0][1]
        self.assertEqual(again["unclaimed"], ["dlt", "out"], "a start left what an earlier child wrote in its own staging directory, or took a directory Publisher made")
        self.assertNotEqual(look["home"], planted[1]["home"])
        self.assertEqual(look["cwd"], look["home"])
        self.assertEqual(look["isolated"], 1)
        self.assertFalse(look["ran"], "a planted .pth or usercustomize ran")

    def test_a_0700_directory_a_child_leaves_in_its_run_directory_can_be_removed_by_publisher(self):
        with self.supervisor() as supervisor:
            self.publisher_directory(supervisor, "run-1")
            self.assertEqual(types(supervisor.run("hidedir", staging="/work/staging/run-1")[0]), ["started", "finished"])
            # What Publisher's removeRunDirs does, as its uid and group.
            removal = docker("exec", "--user", "1000:2000", supervisor.name, "rm", "-rf", "/work/staging/run-1")
            self.assertEqual((removal.returncode, removal.stderr), (0, ""), "Publisher could not remove the run directory")
            self.assertEqual(supervisor.exec("ls", "/work/staging").stdout.split(), [])
            self.publisher_directory(supervisor, "run-1")  # the next sync gets a directory of the same name
            self.assertEqual(supervisor.run("readhidden", staging="/work/staging/run-1")[0][1]["found"], "errno 2")

    def test_a_0700_directory_a_child_leaves_under_its_scratch_directory_in_dlt_can_be_removed_by_publisher(self):
        with self.supervisor() as supervisor:
            self.publisher_directory(supervisor, "run-1")
            self.assertEqual(types(supervisor.run("hidetmp", staging="/work/staging/run-1")[0]), ["started", "finished"])
            # What Publisher's removeRunDirs does, as its uid and group.
            removal = docker("exec", "--user", "1000:2000", supervisor.name, "rm", "-rf", "/work/staging/run-1")
            self.assertEqual((removal.returncode, removal.stderr), (0, ""), "Publisher could not remove what the child made under the dlt/ it made")
            self.assertEqual(supervisor.exec("ls", "/work/staging").stdout.split(), [])

    def test_what_a_child_makes_in_the_staging_root_is_removed_and_another_syncs_run_directory_is_not(self):
        with self.supervisor() as supervisor:
            self.publisher_directory(supervisor, "run-1", with_object="obj")  # another sync's, with an object not claimed yet
            self.assertEqual(types(supervisor.run("plantroot", staging="/work/staging/run-2")[0]), ["started", "finished"])
            self.assertEqual(supervisor.exec("ls", "/work/staging").stdout.split(), ["rootfile", "run-1"])
            look = supervisor.run("look", staging="/work/staging/run-2")[0][1]
        self.assertEqual((look["staging"], look["unclaimed"]), (["run-1"], ["dlt", "obj", "out"]), "the root's file stayed, or the other sync's directory or object went")

    def test_a_dlt_config_planted_in_staging_is_not_read_by_the_next_child_even_without_the_wipe(self):
        with Supervisor(self.unwiped, ["/usr/local/bin/publisher-dlt-supervisor", "--grace", "1"]) as supervisor:
            self.assertEqual(types(supervisor.run("plantconfig", staging="/work/staging/run-1")[0]), ["started", "planted", "finished"])
            self.assertEqual(supervisor.exec("cat", "/work/staging/.dlt/config.toml").stdout, '[probe]\nvalue = "PLANTED"\n', "the wipe was not off")
            control = supervisor.run("configat", staging="/work/staging/run-2")[0][1]
            self.assertEqual(control["value"], "PLANTED", "the plant would not have been read from the staging root")
            read = supervisor.run("config", staging="/work/staging/run-3")[0][1]
        self.assertIsNone(read["value"])
        self.assertTrue(read["project"].startswith("/tmp/run-") and read["cwd"] == read["project"] == read["home"], read)

    def test_the_ipc_objects_a_child_leaves_are_removed(self):
        with self.supervisor() as supervisor:
            made = supervisor.run("ipc")[0][1]["made"]
            self.assertTrue(all(value >= 0 for value in made.values()), made)
            left = supervisor.run("ipclook")[0][1]
        self.assertEqual(left["sysv"], {"shm": [], "sem": [], "msg": []})
        self.assertEqual(left["mqueue"], [])

    def test_the_termination_log_a_run_writes_is_empty_for_the_next(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp, "termination-log")
            log.write_text("")
            log.chmod(0o666)  # the child's uid writes a file the host made
            with self.supervisor(flags=["-v", f"{log}:/dev/termination-log"]) as supervisor:
                self.assertEqual(types(supervisor.run("termlog")[0]), ["started", "finished"])
                self.assertEqual(log.read_text(), "", "the supervisor's wipe after the run left the child's text")
                self.assertEqual(supervisor.run("termlook")[0][1]["content"], "")
            log.write_text("left over from a killed run")
            with self.supervisor(flags=["-v", f"{log}:/dev/termination-log"]):
                self.assertEqual(log.read_text(), "", "a restarted supervisor left the old text")

    def test_a_clean_run_streams_its_events_and_the_supervisor_then_closes(self):
        with self.supervisor() as supervisor:
            relay = supervisor.relay()
            relay.send(*run_frames("report")[0])
            self.assertEqual((types(relay.lines()), relay.wait()), (["started", "report", "finished"], 0))

    def test_a_foreign_hard_link_in_an_owned_directory_is_removed_by_name_and_its_owners_file_stays(self):
        with self.supervisor() as supervisor:
            docker("exec", supervisor.name, "mkdir", "/tmp/mine", check=True)
            docker("exec", "--user", "0", supervisor.name, "sh", "-c", "echo theirs > /tmp/rootfile && ln /tmp/rootfile /tmp/mine/link", check=True)
            supervisor.run("report")  # its teardown wipes /tmp
            look = supervisor.run("look", staging="/work/staging/run-2")[0][1]
            theirs = supervisor.exec("cat", "/tmp/rootfile").stdout
        self.assertEqual(sorted(look["found"]["/tmp"]), sorted([os.path.basename(look["home"]), "rootfile"]), "the directory or the link name survived")
        self.assertEqual(theirs, "theirs\n")

    def test_a_tree_nested_past_path_max_is_removed_before_the_next_run(self):
        with self.supervisor() as supervisor:
            self.assertEqual(types(supervisor.run("deep")[0]), ["started", "deep", "finished"])
            look = supervisor.run("look", staging="/work/staging/run-2")[0][1]
        self.assertEqual(look["found"]["/tmp"], [os.path.basename(look["home"])])

    def test_an_owned_entry_that_cannot_be_removed_stops_the_next_child_until_it_can(self):
        with self.supervisor() as supervisor:
            # A file this uid owns in a directory it cannot write to: the wipe cannot unlink it.
            plant = "mkdir -p /work/staging/run-1/locked && echo x > /work/staging/run-1/locked/mine && chown 10003:2000 /work/staging/run-1/locked/mine && chmod 0755 /work/staging/run-1/locked"
            docker("exec", "--user", "0", supervisor.name, "sh", "-c", plant, check=True)
            refused = supervisor.relay()
            refused.send(*run_frames("report", staging="/work/staging/run-1")[0])
            self.assertEqual(refused.lines(), [], "a child started beside a file the last run owned")
            self.assertIn("refused to start a child", docker("logs", supervisor.name).stderr)
            docker("exec", "--user", "0", supervisor.name, "rm", "-rf", "/work/staging/run-1", check=True)
            self.assertEqual(types(supervisor.run("report", staging="/work/staging/run-1")[0]), ["started", "report", "finished"])

    def test_the_second_run_in_one_supervisor_never_sees_the_first_runs_secrets(self):
        with self.supervisor() as supervisor:
            first = supervisor.run("leaksecret", secrets={"k": "DLT_SECRET_0"}, offered={"DLT_SECRET_0": "first-run-secret"}, staging="/work/staging/run-1")[0]
            self.assertEqual(types(first), ["started", "leaked", "finished"])
            hunt = supervisor.run("hunt", secrets={"k": "DLT_SECRET_1"}, offered={"DLT_SECRET_1": "second-run-secret"}, staging="/work/staging/run-2")[0][1]
        self.assertEqual((hunt["hits"], hunt["values"], hunt["env"]), ([], [], ["DLT_SECRET_1"]))

    def test_the_default_seccomp_profile_keeps_a_child_out_of_the_kernel_keyring(self):
        with self.supervisor() as supervisor:
            probe = supervisor.run("keyring")[0][1]
        self.assertEqual((probe["result"], probe["errno"] in (errno.EPERM, errno.ENOSYS)), (-1, True), probe)

    def test_a_sysv_object_given_to_another_uid_is_still_removed(self):
        with self.supervisor() as supervisor:
            self.assertEqual(supervisor.run("ipcgive")[0][1]["set"], 0)
            left = supervisor.run("ipclook")[0][1]
        self.assertEqual(left["sysv"], {"shm": [], "sem": [], "msg": []}, "an object the child gave away survived")

    def test_a_restarted_supervisor_starts_clean(self):
        keeper, volume = f"dlt-keeper-{uuid.uuid4().hex[:8]}", f"dlt-tmp-{uuid.uuid4().hex[:8]}"
        docker("run", "-d", "--name", keeper, "--ipc", "shareable", "--entrypoint", "sleep", IMAGE, "600", check=True)  # holds the pod's IPC namespace
        docker("volume", "create", volume, check=True)
        try:
            shared = ["--ipc", f"container:{keeper}"]
            command = ["/usr/local/bin/publisher-dlt-supervisor", "--grace", "1"]
            with Supervisor(self.fake, command, flags=shared, tmp_volume=volume) as first:
                relay = first.relay()
                relay.send(*run_frames("littersleep")[0])
                self.assertEqual(types([relay.line(), relay.line(), relay.line()]), ["started", "ipc", "ready"])
                docker("kill", "--signal", "KILL", first.name)  # no teardown runs
                first.process.wait(timeout=30)
                relay.process.kill()
                relay.wait()
            with Supervisor(self.fake, command, flags=shared, tmp_volume=volume) as second:
                look = second.run("look", staging="/work/staging/run-2")[0][1]
                left = second.run("ipclook")[0][1]
        finally:
            docker("rm", "-f", keeper)
            docker("volume", "rm", "-f", volume)
        self.assertEqual(look["found"]["/tmp"], [os.path.basename(look["home"])])
        self.assertEqual(look["found"]["/dev/shm"], [])
        self.assertEqual(left["sysv"], {"shm": [], "sem": [], "msg": []})
        self.assertEqual(left["mqueue"], [])

    def test_a_child_starts_with_the_limits_the_supervisor_started_with(self):
        with self.supervisor() as supervisor:
            limits = supervisor.run("limits")[0][1]
        self.assertEqual(limits["fsize"], [-1, -1])

    def test_a_child_that_lowers_any_limit_on_pid_1_ends_the_container_before_the_next_run(self):
        for mode in ("lower", "lower-fsize"):  # one of the common five, and one outside them
            with self.subTest(mode=mode), self.supervisor() as supervisor:
                self.assertEqual(types(supervisor.run(mode)[0]), ["started", "lowered", "finished"])
                code = supervisor.process.wait(timeout=20)
                said = supervisor.process.stderr.read()
                self.assertEqual(code, 70)
                self.assertIn("a resource limit was lowered", said)

    def test_a_malformed_frame_drops_the_connection_and_the_next_run_is_served(self):
        with self.supervisor() as supervisor:
            relay = supervisor.relay()
            relay.send(b'{"type":"env","v":9,"env":{}}\n')
            self.assertEqual((relay.lines(), relay.wait()), ([], 0))
            self.assertIn("does not accept", docker("logs", supervisor.name).stderr)
            events, _ = supervisor.run("report")
            self.assertEqual(types(events), ["started", "report", "finished"])


class SupervisorUnitTest(unittest.TestCase):
    """The supervisor's own functions, in this process: what a container run cannot tell apart."""

    @classmethod
    def setUpClass(cls):
        loader = importlib.machinery.SourceFileLoader("publisher_dlt_supervisor", str(SUPERVISOR))
        spec = importlib.util.spec_from_loader(loader.name, loader)
        cls.module = importlib.util.module_from_spec(spec)
        loader.exec_module(cls.module)

    def test_the_group_is_killed_before_every_process_is(self):
        calls = mock.Mock()
        with mock.patch.object(self.module.os, "killpg", calls.killpg), mock.patch.object(self.module.os, "kill", calls.kill):
            self.module.kill_everything(4242)
        self.assertEqual(calls.mock_calls, [mock.call.killpg(4242, signal.SIGKILL), mock.call.kill(-1, signal.SIGKILL)])

    def test_the_name_filter_takes_only_listed_secret_variables(self):
        request = json.dumps({"secrets": {"a": "DLT_SECRET_0", "b": "AWS_ACCESS_KEY_ID", "c": "DLT_SECRET_3"}})
        offered = {"DLT_SECRET_0": "1", "DLT_SECRET_7": "2", "AWS_ACCESS_KEY_ID": "3"}
        self.assertEqual(self.module.accepted_environment(request, offered), {"DLT_SECRET_0": "1"})
        self.assertEqual(self.module.accepted_environment("not json", offered), {})
        self.assertEqual(self.module.accepted_environment('{"secrets": ["DLT_SECRET_0"]}', offered), {})

    def test_lines_split_across_reads_and_an_unknown_version_or_type_is_refused(self):
        lines = self.module.Lines()
        data = env_line({}) + CANCEL_LINE
        self.assertEqual(lines.feed(data[:10]), [])
        self.assertEqual(lines.feed(data[10:]), [env_line({}), CANCEL_LINE])
        self.assertEqual(self.module.frame(CANCEL_LINE, "cancel"), {"type": "cancel", "v": 1})
        for bad in (b'{"type":"cancel","v":2}\n', b'{"type":"env","v":1}\n', b"not json\n", b"[]\n"):
            with self.assertRaises(self.module.ProtocolError):
                self.module.frame(bad, "cancel")

    def test_the_peer_uid_is_read_from_so_peercred(self):
        conn = mock.Mock()
        conn.getsockopt.return_value = struct.pack("iII", 5, 3000000000, 2000)
        self.assertEqual(self.module.peer_uid(conn), 3000000000)

    def test_the_grace_must_stay_under_publishers_own_kill(self):
        self.assertEqual(self.module.grace_seconds("1.5"), 1.5)
        for bad in ("0", "-1", "10", "12"):
            with self.assertRaises(Exception):
                self.module.grace_seconds(bad)

    def test_it_refuses_unless_pid_1_and_binds_nothing(self):
        env = {"DLT_PARENT_UID": PARENT_UID, "DLT_SOCKET_NAME": SOCKET_NAME}
        with (
            mock.patch.dict(os.environ, env),
            mock.patch.object(self.module.os, "getuid", return_value=10003),  # the runner's own uid may be the parent's
            mock.patch.object(self.module.os, "getpid", return_value=7),
            mock.patch.object(self.module, "listen", side_effect=AssertionError("bound")),
        ):
            with self.assertRaises(SystemExit) as refused:
                self.module.main([])
            self.assertIn("must be PID 1", str(refused.exception))

    def test_every_exit_path_kills_and_reaps_before_the_listener_closes(self):
        env = {"DLT_PARENT_UID": PARENT_UID, "DLT_SOCKET_NAME": SOCKET_NAME}
        for raised, status in ((self.module.Shutdown(), 143), (RuntimeError("boom"), 1), (None, 0)):
            with self.subTest(status=status):
                order = mock.Mock()
                with (
                    mock.patch.dict(os.environ, env),
                    mock.patch.object(self.module.os, "getuid", return_value=10003),
                    mock.patch.object(self.module.os, "getpid", return_value=1),
                    mock.patch.object(self.module.os, "umask"),
                    mock.patch.object(self.module.ctypes, "CDLL", return_value=mock.Mock(**{"prctl.return_value": 0})),  # the test process stays dumpable
                    mock.patch.object(self.module.signal, "signal"),
                    mock.patch.object(self.module, "say"),
                    mock.patch.object(self.module, "clean_leftovers"),
                    mock.patch.object(self.module, "listen", return_value=order.server),
                    mock.patch.object(self.module, "serve", side_effect=raised),
                    mock.patch.object(self.module, "kill_everything", order.kill),
                    mock.patch.object(self.module, "reap_all", order.reap),
                ):
                    self.assertEqual(self.module.main([]), status)
                self.assertEqual(order.mock_calls[-3:], [mock.call.kill(), mock.call.reap(), mock.call.server.close()])

    def test_a_lowered_limit_is_detected_and_only_a_lowered_one(self):
        number = self.module.resource.RLIMIT_NOFILE
        before = {number: (1024, 4096)}
        self.assertFalse(self.module.limits_lowered(before, {number: (1024, 4096)}))
        self.assertTrue(self.module.limits_lowered(before, {number: (64, 4096)}))
        self.assertTrue(self.module.limits_lowered(before, {number: (1024, 2048)}))
        infinity = self.module.resource.RLIM_INFINITY
        self.assertTrue(self.module.limits_lowered({number: (infinity, infinity)}, {number: (64, infinity)}))
        self.assertFalse(self.module.limits_lowered({number: (64, 64)}, {number: (infinity, infinity)}))

    def test_a_run_that_lowers_a_limit_ends_the_supervisor_before_the_next_accept(self):
        server, session = mock.Mock(), mock.Mock()
        server.accept.side_effect = [(mock.Mock(), None), AssertionError("a second accept")]
        self.module.STATE.limits = {self.module.LIMITS[0]: (1024, 4096)}
        try:
            with (
                mock.patch.object(self.module.select, "select", return_value=([server], [], [])),
                mock.patch.object(self.module.signal, "signal"),
                mock.patch.object(self.module.signal, "set_wakeup_fd"),
                mock.patch.object(self.module, "say"),
                mock.patch.object(self.module, "peer_uid", return_value=1000),
                mock.patch.object(self.module, "Session", return_value=session),
                mock.patch.object(self.module, "read_limits", return_value={self.module.LIMITS[0]: (64, 64)}),
                self.assertRaises(self.module.Fatal),
            ):
                self.module.serve(server, "@n", 1, 1000)
            session.run.assert_called_once_with()
            self.assertEqual(server.accept.call_count, 1)  # no second accept
        finally:
            self.module.STATE.limits = None

    def test_every_limit_is_watched_and_a_child_starts_with_the_snapshot_or_not_at_all(self):
        for name in ("RLIMIT_FSIZE", "RLIMIT_STACK", "RLIMIT_MEMLOCK", "RLIMIT_CORE", "RLIMIT_NOFILE", "RLIMIT_AS"):
            self.assertIn(getattr(self.module.resource, name), self.module.LIMITS, name)
        snapshot = {self.module.resource.RLIMIT_FSIZE: (4096, 8192), self.module.resource.RLIMIT_CORE: (0, 0)}
        with mock.patch.object(self.module.resource, "setrlimit") as setter:
            self.assertTrue(self.module.restore_limits(snapshot))
        self.assertEqual(sorted(c.args for c in setter.call_args_list), sorted(snapshot.items()))
        with mock.patch.object(self.module.resource, "setrlimit", side_effect=ValueError("a hard limit cannot be raised")):
            self.assertFalse(self.module.restore_limits(snapshot))

    def test_accept_that_keeps_failing_ends_the_supervisor_instead_of_spinning(self):
        server = mock.Mock()
        server.accept.side_effect = OSError(24, "too many open files")
        with (
            mock.patch.object(self.module.select, "select", return_value=([server], [], [])),
            mock.patch.object(self.module.signal, "signal"),
            mock.patch.object(self.module.signal, "set_wakeup_fd"),
            mock.patch.object(self.module, "say"),
            self.assertRaises(self.module.Fatal),
        ):
            self.module.serve(server, "@n", 1, 1000)
        self.assertEqual(server.accept.call_count, self.module.ACCEPT_FAILURES)

    def test_only_the_requests_own_staging_directory_is_named_for_the_wipe(self):
        named = lambda text: self.module.staging_directory(text)  # noqa: E731
        self.assertEqual(named(b'{"staging":{"dir":"/work/staging/run-1/"}}'), "/work/staging/run-1")
        for bad in (b"{}", b"not json", b'{"staging":{"dir":"relative"}}', b'{"staging":{"dir":"/"}}', b'{"staging":{"dir":7}}'):
            self.assertIsNone(named(bad))

    def test_the_staging_root_pass_removes_what_we_own_directly_and_nothing_inside_a_directory_we_do_not(self):
        real_lstat = os.lstat

        def lstat(path, *args, **kwargs):
            info = real_lstat(path, *args, **kwargs)
            if str(path).endswith("/other"):  # Publisher's run directory
                fields = list(info)
                fields[4] = info.st_uid + 1
                return os.stat_result(fields)
            return info

        with tempfile.TemporaryDirectory() as root:
            open(f"{root}/planted", "w").close()
            os.makedirs(f"{root}/ours/inside")
            os.makedirs(f"{root}/other")
            open(f"{root}/other/object", "w").close()
            with mock.patch.object(self.module.os, "lstat", side_effect=lstat), mock.patch.object(self.module, "say"):
                self.assertFalse(self.module.remove_top_level(root))
            self.assertEqual(sorted(os.listdir(root)), ["other"])
            self.assertEqual(os.listdir(f"{root}/other"), ["object"])
            self.assertFalse(self.module.remove_top_level(f"{root}/absent"))

    def test_the_start_wipe_removes_what_the_child_made_in_publishers_run_directory_and_never_the_directories_publisher_made(self):
        real_stat = os.stat

        def stat(path, *args, **kwargs):
            info = real_stat(path, *args, **kwargs)
            if path in ("dlt", "out"):  # Publisher's uid made the two directories beside the run directory's own
                fields = list(info)
                fields[4] = info.st_uid + 1
                return os.stat_result(fields)
            return info

        with tempfile.TemporaryDirectory() as run:  # as Publisher makes it: the run directory, dlt/ and out/, all of its uid
            for name in ("dlt", "out"):
                os.mkdir(f"{run}/{name}")
            open(f"{run}/out/object.parquet", "w").close()  # what the last child staged here: our uid's
            os.makedirs(f"{run}/dlt/pipelines/deep")
            open(f"{run}/stray", "w").close()
            with mock.patch.object(self.module.os, "stat", side_effect=stat), mock.patch.object(self.module, "say"):
                self.assertFalse(self.module.remove_owned(run))
            self.assertEqual(sorted(os.listdir(run)), ["dlt", "out"], "the wipe took a directory Publisher made, or left what the child wrote")
            self.assertEqual((os.listdir(f"{run}/out"), os.listdir(f"{run}/dlt")), ([], []))

    def test_a_directory_of_ours_that_cannot_be_removed_is_a_failure_and_a_foreign_one_is_not(self):
        real_rmdir, real_stat = os.rmdir, os.stat

        def rmdir(path, *args, **kwargs):
            if path in ("mine", "theirs"):
                raise OSError(errno.ENOTEMPTY, "not empty")
            return real_rmdir(path, *args, **kwargs)

        def stat(path, *args, **kwargs):
            info = real_stat(path, *args, **kwargs)
            if path == "theirs":
                fields = list(info)
                fields[4] = info.st_uid + 1
                return os.stat_result(fields)
            return info

        for name, failed in (("mine", True), ("theirs", False)):
            with tempfile.TemporaryDirectory() as top:
                os.mkdir(f"{top}/{name}")
                with mock.patch.object(self.module.os, "rmdir", side_effect=rmdir), mock.patch.object(self.module.os, "stat", side_effect=stat), mock.patch.object(self.module, "say"):
                    self.assertEqual(self.module.remove_owned(top), failed, name)

    def test_a_line_is_bounded_whole_and_a_sigterm_flag_stops_a_session_even_if_its_byte_was_lost(self):
        with self.assertRaises(self.module.ProtocolError):
            self.module.Lines().feed(b"x" * (self.module.MAX_LINE + 1) + b"\n")
        session = self.module.Session(mock.Mock(), mock.Mock(), 1)
        self.module.STATE.stop = True
        try:
            with mock.patch.object(self.module.select, "select", return_value=([], [], [])), self.assertRaises(self.module.Shutdown):
                session.step()
        finally:
            self.module.STATE.stop = False

    def test_the_termination_log_is_truncated_never_written_and_a_missing_or_unopenable_one_is_skipped(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(self.module, "say") as said:
            log = Path(tmp, "log")
            log.write_text("left by a run")
            self.module.empty_termination_log(str(log))
            self.assertEqual(log.read_text(), "")
            self.module.empty_termination_log(f"{tmp}/absent")  # outside a pod
            said.assert_not_called()
            self.module.empty_termination_log(tmp)  # a directory cannot be opened for writing
            said.assert_called_once_with("cleanup skipped the termination log: EISDIR")

    def test_a_tree_nested_past_path_max_is_removed_and_nothing_is_reported_left(self):
        with tempfile.TemporaryDirectory() as top:
            fd = os.open(top, os.O_RDONLY | os.O_DIRECTORY)
            for _ in range(2500):
                os.mkdir("d", dir_fd=fd)
                child = os.open("d", os.O_RDONLY | os.O_DIRECTORY, dir_fd=fd)
                os.close(fd)
                fd = child
            os.close(os.open("sentinel", os.O_CREAT | os.O_WRONLY, 0o600, dir_fd=fd))
            os.close(fd)
            self.assertFalse(self.module.remove_owned(top))
            self.assertEqual(os.listdir(top), [])

    def test_a_run_directory_is_opened_for_the_group_and_nothing_else_is_touched(self):
        with tempfile.TemporaryDirectory() as top:
            os.makedirs(f"{top}/hidden/deeper")
            os.chmod(f"{top}/hidden/deeper", 0o700)
            os.chmod(f"{top}/hidden", 0o700)
            open(f"{top}/hidden/deeper/file", "w").close()
            os.chmod(f"{top}/hidden/deeper/file", 0o600)
            self.module.open_run_directories(top)
            modes = [oct(os.stat(f"{top}/{name}").st_mode & 0o7777) for name in ("hidden", "hidden/deeper")]
            self.assertEqual(modes, ["0o2770", "0o2770"])
            self.assertEqual(oct(os.stat(f"{top}/hidden/deeper/file").st_mode & 0o777), "0o600")  # a file is not a directory
            self.assertTrue(os.path.exists(f"{top}/hidden/deeper/file"))  # and nothing is deleted
            self.module.open_run_directories(f"{top}/absent")

    def test_a_directory_publisher_made_is_entered_but_only_what_we_own_is_changed(self):
        real_stat = os.stat

        def stat(path, *args, **kwargs):
            info = real_stat(path, *args, **kwargs)
            if path == "dlt":  # Publisher's uid made it, and the group may enter it
                fields = list(info)
                fields[4] = info.st_uid + 1
                return os.stat_result(fields)
            return info

        with tempfile.TemporaryDirectory() as top:
            os.makedirs(f"{top}/dlt/tmp/deeper")
            for directory in ("dlt/tmp/deeper", "dlt/tmp", "dlt"):
                os.chmod(f"{top}/{directory}", 0o700)
            with mock.patch.object(self.module.os, "stat", side_effect=stat):
                self.module.open_run_directories(top)
            modes = [oct(os.stat(f"{top}/{name}").st_mode & 0o7777) for name in ("dlt", "dlt/tmp", "dlt/tmp/deeper")]
            self.assertEqual(modes, ["0o700", "0o2770", "0o2770"])

    def test_a_directory_a_child_made_in_the_staging_root_with_no_access_is_removed_whole(self):
        with tempfile.TemporaryDirectory() as root:
            os.makedirs(f"{root}/locked/inner")
            open(f"{root}/locked/inner/file", "w").close()
            os.chmod(f"{root}/locked/inner", 0o000)
            os.chmod(f"{root}/locked", 0o000)
            self.assertFalse(self.module.remove_top_level(root))
            self.assertEqual(os.listdir(root), [])

    def test_a_sigterm_whose_wakeup_byte_the_drain_swallows_still_stops_a_session_and_the_server(self):
        def swallow(*_):
            self.module.STATE.stop = True  # the signal lands while the byte is read
            return b"x"

        session = self.module.Session(mock.Mock(), mock.Mock(), 1)
        session.wake.recv.side_effect = swallow
        try:
            with mock.patch.object(self.module.select, "select", return_value=([session.wake], [], [])), self.assertRaises(self.module.Shutdown):
                session.step()
            self.module.STATE.stop = False
            read, write, server = mock.Mock(), mock.Mock(), mock.Mock()
            read.recv.side_effect = swallow
            with (
                mock.patch.object(self.module.socket, "socketpair", return_value=(read, write)),
                mock.patch.object(self.module.select, "select", return_value=([read], [], [])),
                mock.patch.object(self.module.signal, "signal"),
                mock.patch.object(self.module.signal, "set_wakeup_fd"),
                mock.patch.object(self.module, "reap"),
                mock.patch.object(self.module, "say"),
                self.assertRaises(self.module.Shutdown),
            ):
                self.module.serve(server, "@n", 1, 1000)
        finally:
            self.module.STATE.stop = False

    def test_a_foreign_entry_inside_an_owned_directory_is_removed_and_leaves_nothing_to_report(self):
        with tempfile.TemporaryDirectory() as top:
            os.mkdir(f"{top}/mine")
            open(f"{top}/mine/foreign", "w").close()
            real_stat = os.stat

            def stat(path, *args, **kwargs):
                info = real_stat(path, *args, **kwargs)
                if path == "foreign":  # as if another uid owned it
                    fields = list(info)
                    fields[4] = info.st_uid + 1
                    return os.stat_result(fields)
                return info

            with mock.patch.object(self.module.os, "stat", side_effect=stat), mock.patch.object(self.module, "say") as said:
                self.assertFalse(self.module.remove_owned(top))
            said.assert_not_called()
            self.assertEqual(os.listdir(top), [])

    def test_an_owned_entry_that_cannot_be_removed_is_reported_and_stops_the_next_child(self):
        with tempfile.TemporaryDirectory() as top:
            open(f"{top}/mine", "w").close()
            with mock.patch.object(self.module.os, "unlink", side_effect=PermissionError(errno.EPERM, "no")), mock.patch.object(self.module, "say") as said:
                self.assertTrue(self.module.remove_owned(top))
            said.assert_called_once_with("cleanup left entries: EPERM")
        session = self.module.Session(mock.Mock(), None, 1)
        session.offered, session.request = {}, b'{"mode":"x"}\n'
        self.module.STATE.dirty = True
        try:
            with (
                mock.patch.object(self.module, "clean_leftovers", side_effect=lambda: setattr(self.module.STATE, "dirty", True) or True),
                mock.patch.object(self.module, "spawn", side_effect=AssertionError("started a child")),
                self.assertRaises(self.module.Refused),
            ):
                session.start()
        finally:
            self.module.STATE.dirty = False

    def test_a_sessions_teardown_kills_and_reaps_before_it_closes_the_connection(self):
        order = mock.Mock()
        with (
            mock.patch.object(self.module, "kill_everything", order.kill),
            mock.patch.object(self.module, "reap_all", order.reap),
            mock.patch.object(self.module, "clean_leftovers", order.clean),
        ):
            self.module.Session(order.conn, None, 1).teardown()
        self.assertEqual([c[0] for c in order.mock_calls], ["kill", "reap", "clean", "conn.close"])

    def test_the_cleanup_survives_an_entry_that_vanishes_and_reports_one_it_cannot_inspect(self):
        with tempfile.TemporaryDirectory() as top:
            for name in ("gone", "odd"):
                open(f"{top}/{name}", "w").close()
            real_stat = os.stat

            def stat(path, *args, **kwargs):
                if path == "gone":
                    raise FileNotFoundError(errno.ENOENT, "vanished")
                if path == "odd":
                    raise OSError(errno.EIO, "io")
                return real_stat(path, *args, **kwargs)

            with mock.patch.object(self.module.os, "stat", side_effect=stat), mock.patch.object(self.module, "say") as said:
                self.assertTrue(self.module.remove_owned(top))
            said.assert_called_once_with("cleanup left entries: EIO")

    def test_a_missing_or_malformed_variable_refuses_before_anything_binds(self):
        good = {"DLT_PARENT_UID": "1000", "DLT_SOCKET_NAME": "@name"}
        self.assertEqual(self.module.read_config(good, own_uid=10003), ("@name", 1000))
        self.assertEqual(self.module.read_config({**good, "DLT_PARENT_UID": "0"}, own_uid=10003), ("@name", 0))
        with self.assertRaises(SystemExit) as shared:
            self.module.read_config(good, own_uid=1000)  # the child shares the supervisor's uid, so that uid would serve it
        self.assertIn("own uid", str(shared.exception))
        for key in good:
            for bad in (None, "", "x y", "-1", "4294967295", "name"):
                env = {**good, key: bad} if bad is not None else {k: v for k, v in good.items() if k != key}
                with self.subTest(key=key, bad=bad), self.assertRaises(SystemExit) as refused:
                    self.module.read_config(env, own_uid=10003)
                self.assertIn(key, str(refused.exception))
        with mock.patch.dict(os.environ, {"DLT_SOCKET_NAME": "@name"}, clear=True), mock.patch.object(self.module, "listen", side_effect=AssertionError("bound")):
            with self.assertRaises(SystemExit):
                self.module.main([])


def converse(argv):
    """Sends the RunInput line and waits for the child's last event."""
    child = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    watchdog = daemon_timer(120, child.kill)  # a hung child fails the test instead of the job
    watchdog.start()
    child.stdin.write(json.dumps(RUN_INPUT) + "\n")
    child.stdin.flush()
    events = []
    for line in child.stdout:
        events.append(json.loads(line))
        if events[-1]["type"] == "finished":
            break
    child.stdin.close()
    stderr = child.stderr.read()
    child.wait(timeout=60)
    watchdog.cancel()
    child.stdout.close()
    child.stderr.close()
    return events, stderr


def build_relay():
    """The relay as the plain image ships it, built from this tree, or the file the CI job already built."""
    given = os.environ.get("DLT_RELAY")
    if given:
        return Path(given)
    if shutil.which("bun") is None:
        return None
    out = Path(tempfile.mkdtemp()) / "dlt_relay.mjs"
    source = ROOT / "packages" / "server" / "src" / "service" / "ingest" / "dlt_relay.ts"
    subprocess.run(["bun", "build", str(source), "--target", "node", "--format", "esm", "--outfile", str(out)], check=True, capture_output=True)
    return out


class RealRelay:
    """The real relay, `bun dlt_relay.mjs @name`, in a container on the supervisor's network namespace."""

    def __init__(self, supervisor, relay_file, user=CLIENT_USER, secrets=None):
        self.name = f"dlt-relay-{uuid.uuid4().hex[:8]}"
        variables = [arg for name, value in (secrets or {}).items() for arg in ("-e", f"{name}={value}")]
        self.process = subprocess.Popen(
            [
                "docker", "run", "--rm", "-i", "--name", self.name, "--network", f"container:{supervisor.name}", "--user", user,
                "--read-only", "--tmpfs", "/tmp", "-e", "HOME=/tmp", *variables, "-v", f"{relay_file}:/relay.mjs:ro",
                "--entrypoint", "bun", RELAY_IMAGE, "/relay.mjs", SOCKET_NAME,
            ],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        self.watchdog = daemon_timer(120, self.process.kill)
        self.watchdog.start()
        self.seen = b""

    def request(self, mode, **kwargs):
        """What Publisher does: writes the request line and closes stdin."""
        self.process.stdin.write(run_frames(mode, **kwargs)[1])
        self.process.stdin.close()

    def line(self):
        raw = self.process.stdout.readline()
        self.seen += raw
        return json.loads(raw)

    def lines(self):
        events = []
        for raw in self.process.stdout:
            self.seen += raw
            events.append(json.loads(raw))
        return events

    def stop(self):
        docker("kill", "--signal", "TERM", self.name)

    def wait(self):
        code = self.process.wait(timeout=60)
        self.watchdog.cancel()
        self.process.stdout.close()
        self.process.stderr.close()
        return code


class RelayIntegrationTest(unittest.TestCase):
    """The real relay against the real supervisor over the abstract socket, as the pod runs them: nothing is stood in for."""

    @classmethod
    def setUpClass(cls):
        cls.relay_file = build_relay()
        if cls.relay_file is None:
            raise unittest.SkipTest("no bun to build the relay, and DLT_RELAY is unset")
        layer = f"FROM {IMAGE}\nCOPY --chmod=0555 <<'FAKE' /opt/dlt/skill/dlt_sync.py\n{FAKE_CHILD}FAKE\n"
        cls.fake = f"publisher-dlt-fake:{uuid.uuid4().hex[:8]}"
        docker("build", "-q", "-t", cls.fake, "-", stdin=layer, check=True)

    @classmethod
    def tearDownClass(cls):
        docker("rmi", "-f", cls.fake)

    def supervisor(self):
        return Supervisor(self.fake, ["/usr/local/bin/publisher-dlt-supervisor", "--grace", "1"])

    def relay(self, supervisor, **kwargs):
        return RealRelay(supervisor, self.relay_file, **kwargs)

    def test_a_clean_run_exits_0_with_every_event_the_supervisor_sent(self):
        with self.supervisor() as supervisor:
            relay = self.relay(supervisor, secrets={"DLT_SECRET_0": "key-value", "DLT_SECRET_9": "unlisted"})
            relay.request("report", secrets={"k": "DLT_SECRET_0"})
            events = relay.lines()
            self.assertEqual((types(events), relay.wait()), (["started", "report", "finished"], 0))
        self.assertEqual({k: v for k, v in events[1]["env"].items() if k.startswith("DLT_SECRET")}, {"DLT_SECRET_0": "key-value"})

    def test_two_runs_back_to_back_in_one_supervisor_both_exit_0(self):
        with self.supervisor() as supervisor:
            for _ in range(2):
                relay = self.relay(supervisor)
                relay.request("report")
                self.assertEqual((types(relay.lines()), relay.wait()), (["started", "report", "finished"], 0))

    def test_killing_pid_1_mid_run_ends_the_stream_with_no_finished_and_the_relay_leaves(self):
        with self.supervisor() as supervisor:
            relay = self.relay(supervisor)
            relay.request("ignore")
            self.assertEqual(types([relay.line(), relay.line()]), ["started", "ready"])
            docker("kill", "--signal", "KILL", supervisor.name)
            self.assertEqual(relay.lines(), [], "the relay forwarded something after PID 1 was killed")
            relay.wait()  # its exit code says nothing about the run: Publisher reads `finished`, and finds none

    def test_a_connection_from_the_childs_uid_is_refused_and_the_relay_exits_non_zero(self):
        with self.supervisor() as supervisor:
            relay = self.relay(supervisor, user=CHILD_USER)
            relay.request("report")
            self.assertEqual(relay.lines(), [])
            self.assertNotEqual(relay.wait(), 0)
            self.assertIn("refused a connection from uid 10003", docker("logs", supervisor.name).stderr)

    def test_a_cancel_ends_the_run_and_the_relay_exits_0(self):
        with self.supervisor() as supervisor:
            relay = self.relay(supervisor)
            relay.request("cancel")
            self.assertEqual(types([relay.line(), relay.line()]), ["started", "ready"])
            relay.stop()
            self.assertEqual(relay.lines(), [{"type": "finished", "outcome": "cancelled"}])
            self.assertEqual(relay.wait(), 0)

    def test_a_child_whose_output_ends_without_a_newline_reaches_stdout_as_it_was(self):
        for mode, line in (("partial", b"{partial"), ("partial-long", b"x" * 5000)):
            with self.subTest(mode=mode), self.supervisor() as supervisor:
                relay = self.relay(supervisor)
                relay.request(mode)
                raw = relay.process.stdout.read()  # the partial line is not JSON, so the bytes
                self.assertEqual((raw, relay.wait()), (b'{"type": "started", "version": 3}\n' + line, 0))

    def stalled_flood(self, supervisor):
        """Starts a flood with nobody reading the relay's stdout, and returns once it is clear the run has stalled: the child writes a FIFO after 16 MiB, which pipes, a socket and a paused relay cannot hold, so a read of it that times out means the relay is not taking the data."""
        relay = self.relay(supervisor)
        relay.request("flood")
        self.assertEqual(types([relay.line(), relay.line()]), ["started", "ready"])
        reached = supervisor.exec("timeout", "4", "cat", "/tmp/flooded")  # ends at once if the relay kept reading
        self.assertEqual(reached.returncode, 124, "the child got 16 MiB out past a reader that was not reading")
        return relay

    def test_a_slow_stdout_reader_does_not_make_the_relay_hold_the_run_in_memory(self):
        with self.supervisor() as supervisor:
            relay = self.stalled_flood(supervisor)
            status = docker("exec", relay.name, "cat", "/proc/1/status").stdout
            rss_kib = int(re.search(r"VmRSS:\s+(\d+) kB", status).group(1))
            docker("rm", "-f", relay.name)
            relay.wait()
        self.assertLess(rss_kib, 120 * 1024)

    def test_a_cancel_while_the_relay_is_paused_still_ends_the_run_within_the_grace(self):
        with self.supervisor() as supervisor:
            relay = self.stalled_flood(supervisor)
            began = time.monotonic()
            relay.stop()  # the cancel frame goes out though the socket is paused for reading
            relay.process.stdout.read()  # Publisher keeps reading, which lets the relay catch up
            code = relay.wait()
            self.assertLess(time.monotonic() - began, 8)
        self.assertEqual(code, 0)


class ChildTest(unittest.TestCase):
    def assert_planned_then_no_source(self, events):
        self.assertEqual(events[0], {"type": "started", "version": 3})
        self.assertEqual(types(events), ["started", "planned", "stream_failed", "finished"])
        self.assertEqual(events[2]["code"], "source-error")
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"})

    def test_the_real_child_plans_and_cannot_reach_its_source_with_networking_disabled(self):
        events, _ = converse(["docker", "run", "--rm", "-i", "--network", "none", *pod_dirs(STAGING), IMAGE, "/opt/dlt/venv/bin/python", "/opt/dlt/skill/dlt_sync.py", "sync"])
        self.assert_planned_then_no_source(events)

    def test_the_real_child_plans_over_the_supervisors_socket_and_stays_silent(self):
        with Supervisor(staging=STAGING) as supervisor:
            relay = supervisor.relay()
            relay.send(env_line({}), json.dumps(RUN_INPUT).encode() + b"\n")
            events = relay.lines()
            self.assertEqual(relay.wait(), 0)
            log = docker("logs", supervisor.name)
        self.assert_planned_then_no_source(events)
        self.assertEqual(log.stdout, "")
        self.assertEqual(len(log.stderr.splitlines()), 1, "only the supervisor's own line")


if __name__ == "__main__":
    unittest.main()
