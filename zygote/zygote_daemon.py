import collections
import ctypes
import errno
import fcntl
import functools
import gc
import io
import itertools
import json
import math
import os
import random
import re
import selectors
import signal
import statistics
import sys
import time
import traceback

# Pre-import heavy scientific libraries ONCE before gc.freeze() so all
# forked children inherit them instantly via Linux Copy-on-Write (CoW).
try:
    import numpy as np
    HAS_NUMPY = True
except ImportError:
    np = None
    HAS_NUMPY = False

MAX_OUTPUT_BYTES = 1024 * 1024  # 1 MiB cap per stream (matches NsjailSandbox)
DEFAULT_FSIZE_BYTES = 16 * 1024 * 1024  # 16 MiB max single file write


def load_sandbox_lib():
    # ok so this libzygote_sandox.so executable is made from the sandbox_helper . it is basically compiled machine code of 2 functions.. 
    lib = ctypes.CDLL("/mnt/libzygote_sandbox.so", use_errno=True) #load the .so file 
    lib.spawn_isolated_child.argtypes = []
    lib.spawn_isolated_child.restype = ctypes.c_int

    lib.lockdown_child.argtypes = [
        ctypes.c_int,        # stdin_fd
        ctypes.c_int,        # stdout_fd
        ctypes.c_int,        # stderr_fd
        ctypes.c_uint,       # uid
        ctypes.c_ulonglong,  # mem_limit_bytes
        ctypes.c_ulonglong,  # pids_limit
        ctypes.c_ulonglong,  # fsize_bytes
    ]
    lib.lockdown_child.restype = ctypes.c_int
    return lib


def set_nonblocking(fd: int) -> None:
    flags = fcntl.fcntl(fd, fcntl.F_GETFL)
    fcntl.fcntl(fd, fcntl.F_SETFL, flags | os.O_NONBLOCK)


def run_child_payload(lib, req, stdin_r, stdout_w, stderr_w):
    """
    Runs inside the newly cloned child (PID 1 in its private PID namespace).
    Applies the strict 5-step C lockdown, re-seeds PRNGs, and executes user code.
    """
    uid = int(req.get("uid", 1000))
    mem_bytes = int(req.get("mem_bytes", 128 * 1024 * 1024))
    pids_limit = int(req.get("pids_limit", 64))
    fsize_bytes = int(req.get("fsize_bytes", DEFAULT_FSIZE_BYTES))

    rc = lib.lockdown_child(
        stdin_r,
        stdout_w,
        stderr_w,
        uid,
        mem_bytes,
        pids_limit,
        fsize_bytes,
    )
    if rc != 0:
        err = ctypes.get_errno()
        msg = f"[Zygote] Child sandbox lockdown failed (step={rc}, errno={err})\n".encode()
        try:
            os.write(stderr_w, msg)
        except OSError:
            pass
        os._exit(250)

    # Reset SIGCHLD handler and wakeup fd inherited from Zygote parent
    signal.set_wakeup_fd(-1)
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)

    # Re-bind Python stdio wrappers to the newly dup2'd FDs 0, 1, 2
    sys.stdin = io.TextIOWrapper(io.FileIO(0, "r", closefd=False), encoding="utf-8", errors="replace")
    sys.stdout = io.TextIOWrapper(io.FileIO(1, "w", closefd=False), encoding="utf-8", errors="replace", line_buffering=True)
    sys.stderr = io.TextIOWrapper(io.FileIO(2, "w", closefd=False), encoding="utf-8", errors="replace", line_buffering=True)

    # Re-seed PRNGs with fresh kernel entropy so forked jobs never share random streams
    seed_bytes = os.urandom(4)
    seed_int = int.from_bytes(seed_bytes, "little")
    random.seed(seed_int)
    if HAS_NUMPY and np is not None:
        np.random.seed(seed_int)

    # Clean execution namespace for untrusted code
    user_globals = {
        "__name__": "__main__",
        "__builtins__": __builtins__,
    }

    exit_code = 0
    try:
        compiled = compile(req["code"], "<job>", "exec")
        exec(compiled, user_globals)
    except SystemExit as e:
        if e.code is None:
            exit_code = 0
        elif isinstance(e.code, int):
            exit_code = e.code
        else:
            sys.stderr.write(f"{e.code}\n")
            exit_code = 1
    except BaseException:
        traceback.print_exc(file=sys.stderr)
        exit_code = 1
    finally:
        try:
            sys.stdout.flush()
        except Exception:
            pass
        try:
            sys.stderr.flush()
        except Exception:
            pass

    os._exit(exit_code & 0xFF)


class ActiveJob:
    __slots__ = (
        "job_id",
        "pid",
        "start_time",
        "deadline",
        "timeout_secs",
        "stdout_fd",
        "stderr_fd",
        "stdout_buf",
        "stderr_buf",
        "stdout_closed",
        "stderr_closed",
        "reaped",
        "exit_code",
        "timed_out",
    )

    def __init__(self, job_id, pid, timeout_secs, stdout_fd, stderr_fd):
        now = time.monotonic()
        self.job_id = job_id
        self.pid = pid
        self.start_time = now
        self.deadline = now + max(1, int(timeout_secs))
        self.timeout_secs = int(timeout_secs)
        self.stdout_fd = stdout_fd
        self.stderr_fd = stderr_fd
        self.stdout_buf = bytearray()
        self.stderr_buf = bytearray()
        self.stdout_closed = False
        self.stderr_closed = False
        self.reaped = False
        self.exit_code = None
        self.timed_out = False


def main():
    lib = load_sandbox_lib()

    # Freeze all pre-imported objects out of GC generation tracking so
    # subsequent GC cycles in children don't dirty Copy-on-Write pages.

    # so here , what happens at a high level is that when we do import numpy (or any orthe lib) python loads a lot of objects / module / types into the heap . 
    # and for gc python maintains a refcount for each of these objects , in doing this python keeps writing to those objects. and since the process inherited 
    # the python heap objects from the parent , any writes to the shared objects results in a copy . for each job we get a different copy of the shared objects. causing copying of potentially mbs of data

    gc.collect()
    gc.freeze()

    # ran once and what this does is: python categorises objects into 3 gens , gen 0 gen1 gen2 based on how long they live for.
    #collect does a garbage collection sweep and freeze promotes any that survived to gen3 (permanent objects) 

    # Use raw FD 0/1 for broker JSON-line framing (strictly single-threaded event loop)
    broker_in_fd = sys.stdin.fileno()
    broker_out_fd = sys.stdout.fileno()
    set_nonblocking(broker_in_fd) 
    # done so that we can read from input fd in a non blocking manner (cuz we have multiple inputs and outputs per job) so we cant wait for one job to completely finish writting (that means sending a '\0' or a EOF) 

    selector = selectors.DefaultSelector()
    selector.register(broker_in_fd, selectors.EVENT_READ, data=("broker", None))

    # Self-pipe wakeup for SIGCHLD so exiting children wake selector.select()
    # in microseconds instead of waiting for poll_timeout. 

    #since signals are not pipe events (they arent sent over via pipes) so we use a trick : self pipe . wherin 
    sig_r, sig_w = os.pipe()
    set_nonblocking(sig_r)
    set_nonblocking(sig_w)
    signal.signal(signal.SIGCHLD, lambda signum, frame: None)
    signal.set_wakeup_fd(sig_w, warn_on_full_buffer=False) #this sets up the trick , basically a read and write pipe to and from self. sends over some bytes whenever detects a sigchild and that wakes our self 
    selector.register(sig_r, selectors.EVENT_READ, data=("sigchld", None))

    # Signal readiness to the Rust broker
    os.write(broker_out_fd, b'{"ready":true}\n')

    active_jobs = {}  # pid -> ActiveJob
    in_buf = bytearray()
    broker_eof = False

    def send_response(resp: dict):
        payload = (json.dumps(resp, separators=(",", ":")) + "\n").encode("utf-8")
        view = memoryview(payload)
        sent = 0
        while sent < len(payload):
            try:
                n = os.write(broker_out_fd, view[sent:])
                sent += n
            except BlockingIOError:
                time.sleep(0.001)

    def finish_if_ready(job: ActiveJob):
        if not (job.reaped and job.stdout_closed and job.stderr_closed):
            return
        active_jobs.pop(job.pid, None)
        duration_ms = int((time.monotonic() - job.start_time) * 1000)
        stderr_str = job.stderr_buf.decode("utf-8", errors="replace")
        if job.timed_out:
            stderr_str += (
                f"\n[Broker] Execution timed out after {job.timeout_secs} seconds "
                f"and was forcibly killed (Zygote)."
            )
        send_response({
            "id": job.job_id,
            "stdout": job.stdout_buf.decode("utf-8", errors="replace"),
            "stderr": stderr_str,
            "exit_code": None if job.timed_out else job.exit_code,
            "timed_out": job.timed_out,
            "duration_ms": duration_ms,
        })

    def launch_job(req: dict):
        job_id = req["id"]
        timeout_secs = int(req.get("timeout_secs", 10))
        stdin_data = req.get("stdin")

        stdin_r, stdin_w = os.pipe()
        stdout_r, stdout_w = os.pipe()
        stderr_r, stderr_w = os.pipe()

        # Pre-fill stdin pipe if provided (fits comfortably within 64KB Linux pipe buffer)
        if stdin_data:
            raw_in = stdin_data.encode("utf-8")
            try:
                set_nonblocking(stdin_w)
                os.write(stdin_w, raw_in)
            except OSError:
                pass
        os.close(stdin_w)

        pid = lib.spawn_isolated_child()
        if pid < 0:
            err = ctypes.get_errno()
            os.close(stdin_r)
            os.close(stdout_r)
            os.close(stdout_w)
            os.close(stderr_r)
            os.close(stderr_w)
            send_response({
                "id": job_id,
                "stdout": "",
                "stderr": f"[Zygote] clone() failed: errno={err} ({os.strerror(err)})",
                "exit_code": 1,
                "timed_out": False,
                "duration_ms": 0,
            })
            return

        if pid == 0:
            # Child process: never returns!
            run_child_payload(lib, req, stdin_r, stdout_w, stderr_w)
            os._exit(255)

        # Parent process: close child ends of pipes and register readers
        os.close(stdin_r)
        os.close(stdout_w)
        os.close(stderr_w)
        set_nonblocking(stdout_r) # pipe parent --- job
        set_nonblocking(stderr_r)

        job = ActiveJob(job_id, pid, timeout_secs, stdout_r, stderr_r)
        active_jobs[pid] = job
        selector.register(stdout_r, selectors.EVENT_READ, data=("stdout", job))
        selector.register(stderr_r, selectors.EVENT_READ, data=("stderr", job))

    def drain_pipe(fd: int, kind: str, job: ActiveJob):
        buf = job.stdout_buf if kind == "stdout" else job.stderr_buf
        while True:
            try:
                chunk = os.read(fd, 8192)
            except BlockingIOError:
                return
            except OSError:
                chunk = b""

            if not chunk:
                try:
                    selector.unregister(fd)
                except Exception:
                    pass
                try:
                    os.close(fd)
                except OSError:
                    pass
                if kind == "stdout":
                    job.stdout_closed = True
                else:
                    job.stderr_closed = True
                finish_if_ready(job)
                return

            remaining = MAX_OUTPUT_BYTES - len(buf)
            if remaining > 0:
                buf.extend(chunk[:remaining])

    while True:
        # Compute poll timeout (short tick when jobs are active to enforce deadlines accurately)
        poll_timeout = 0.01 if active_jobs else 0.2
        events = selector.select(timeout=poll_timeout)

        for key, _ in events:
            kind, job = key.data
            if kind == "sigchld":
                try:
                    os.read(sig_r, 4096)
                except OSError:
                    pass
                continue
            if kind == "broker":
                while True:
                    try:
                        chunk = os.read(broker_in_fd, 16384)
                    except BlockingIOError:
                        break
                    except OSError:
                        chunk = b""

                    if not chunk:
                        broker_eof = True
                        try:
                            selector.unregister(broker_in_fd)
                        except Exception:
                            pass
                        break
                    in_buf.extend(chunk)

                while True:
                    nl = in_buf.find(b"\n")
                    if nl < 0:
                        break
                    line = bytes(in_buf[:nl]).strip()
                    del in_buf[:nl + 1]
                    if not line:
                        continue
                    try:
                        req = json.loads(line.decode("utf-8"))
                        if req.get("action") == "shutdown":
                            broker_eof = True
                        else:
                            launch_job(req)
                    except Exception as e:
                        send_response({
                            "id": "unknown",
                            "stdout": "",
                            "stderr": f"[Zygote] Invalid request: {e}",
                            "exit_code": 1,
                            "timed_out": False,
                            "duration_ms": 0,
                        })
            else:
                drain_pipe(key.fd, kind, job)

        # Enforce wall-clock timeouts (SIGKILL to PID 1 of CLONE_NEWPID atomically kills entire tree)
        now = time.monotonic()
        for pid, job in list(active_jobs.items()):
            if not job.reaped and not job.timed_out and now >= job.deadline:
                job.timed_out = True
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass

        # Reap all exited children cleanly (zero zombies!)
        while active_jobs:
            try:
                pid, status = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                break
            if pid <= 0:
                break
            job = active_jobs.get(pid)
            if job is not None:
                job.reaped = True
                if os.WIFEXITED(status):
                    job.exit_code = os.WEXITSTATUS(status)
                elif os.WIFSIGNALED(status):
                    job.exit_code = 128 + os.WTERMSIG(status)
                else:
                    job.exit_code = 1
                finish_if_ready(job)

        if broker_eof and not active_jobs:
            break


if __name__ == "__main__":
    main()
