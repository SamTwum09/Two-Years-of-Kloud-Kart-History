"""W4 probe orchestrator (approved 2026-12-14). Plain python inside the spark container. Synthetic only.
Runs T1-T10 against the PROTOTYPE launcher; stops at the first FAIL and goes straight to teardown."""

import fcntl
import json
import os
import signal
import subprocess
import time

HERE = os.path.dirname(os.path.abspath(__file__))
L, J = os.path.join(HERE, "probe_w4_launcher.py"), os.path.join(HERE, "probe_w4_job.py")
LOCK, LOG = "/home/jovyan/lake/locks/kk_writer.lock", "/tmp/kk_w4"
os.makedirs(LOG, exist_ok=True)
INODE = os.stat(LOCK).st_ino
RESULTS, n = {}, 0


def p(*a):
    print(*a, flush=True)


# ---------- process inspection ----------
def pstat(pid):
    try:
        s = open(f"/proc/{pid}/stat").read()
    except OSError:
        return None
    r = s[s.rindex(")") + 2 :].split()
    return {
        "pid": pid,
        "comm": s[s.index("(") + 1 : s.rindex(")")],
        "state": r[0],
        "ppid": int(r[1]),
        "pgid": int(r[2]),
    }


def allp():
    return [x for x in (pstat(int(d)) for d in os.listdir("/proc") if d.isdigit()) if x]


def alive(pid):
    x = pstat(pid)
    return bool(x) and x["state"] != "Z"


def group(pgid):
    return [(x["pid"], x["comm"]) for x in allp() if x["pgid"] == pgid and x["state"] != "Z"]


def fd_holders():
    hs = []
    for d in os.listdir("/proc"):
        if d.isdigit():
            try:
                for f in os.listdir(f"/proc/{d}/fd"):
                    if os.readlink(f"/proc/{d}/fd/{f}") == LOCK:
                        x = pstat(int(d))
                        hs.append((int(d), x["comm"] if x else "?"))
                        break
            except OSError:
                pass
    return hs


def proc_locks():
    out = []
    for line in open("/proc/locks"):
        f = line.split()
        if len(f) > 5 and f[1] == "FLOCK" and int(f[5].split(":")[2]) == INODE:
            out.append(int(f[4]))
    return out


def lslocks():
    r = subprocess.run(
        ["lslocks", "--noheadings", "-o", "COMMAND,PID,TYPE,MODE,INODE,PATH"], capture_output=True, text=True
    )
    return [" ".join(l.split()) for l in r.stdout.splitlines() if str(INODE) in l.split()]


def lock_free():
    fd = os.open(LOCK, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(fd, fcntl.LOCK_UN)
        return True
    except BlockingIOError:
        return False
    finally:
        os.close(fd)


def observe(label):
    h = fd_holders()
    p(f"    [{label}] fd holders={h} /proc/locks pid={proc_locks()} lslocks={lslocks()} lock_free={lock_free()}")
    return h


# ---------- launching ----------
def logf(name):
    global n
    n += 1
    return f"{LOG}/{n:02d}_{name}.log"


def launch(run, job, origin="terminal"):
    lf = logf(run)
    cmd = f"exec python {L} --origin {origin} --run {run} -- {' '.join(job)}"
    p(f"  $ bash -c '{cmd}'   (log {os.path.basename(lf)})")
    pr = subprocess.Popen(["bash", "-c", cmd], stdout=open(lf, "w"), stderr=subprocess.STDOUT)
    pr.lf = lf
    return pr


def plain_submit(name, job, env_extra):
    lf = logf(name)
    p(
        f"  $ {' '.join(f'{k}=<{v if v in ("forged", "UNSET") else "token copied from lock file"}>' for k, v in env_extra.items())} spark-submit --driver-memory 768m {os.path.basename(J)} {' '.join(job)}   (no launcher; log {os.path.basename(lf)})"
    )
    env = dict(os.environ)
    env.pop("KK_W4_TOKEN", None)
    env.update({k: v for k, v in env_extra.items() if v != "UNSET"})
    r = subprocess.run(
        ["spark-submit", "--driver-memory", "768m", J, *job],
        stdout=open(lf, "w"),
        stderr=subprocess.STDOUT,
        env=env,
        timeout=180,
    )
    return r.returncode, lines(lf)


def lines(lf, key=None):
    return [l.rstrip() for l in open(lf) if l.startswith("[") and (key is None or key in l)]


def wait_key(lf, key, timeout=180):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if lines(lf, key):
            return True
        time.sleep(0.25)
    return False


def show(
    lf,
    keys=(
        "LOCK",
        "BUSY",
        "SPAWNED",
        "SELF-CHECK",
        "SIGTERM",
        "CHILD EXITED",
        "LOOP DONE",
        "SETUP",
        "SNAPSHOTS",
        "namespaces",
        "ABORT",
    ),
):
    for l in lines(lf):
        if any(k in l for k in keys):
            p("    " + l[:400])


def last_write(lf):
    w = lines(lf, "WRITE committed")
    return w[-1].split()[-1] if w else None


def jvm_and_driver(launcher_pid):
    kids = [x for x in allp() if x["ppid"] == launcher_pid and x["comm"] == "java"]
    jvm = kids[0]["pid"] if kids else None
    drv = [x["pid"] for x in allp() if jvm and x["ppid"] == jvm and x["comm"].startswith("python")]
    return jvm, (drv[0] if drv else None)


def verify_group(pgid, allowed, forbidden):
    g = group(pgid)
    ok = (
        pgid not in forbidden
        and all(pid in allowed for pid, _ in g)
        and all(c in ("python", "python3", "java") for _, c in g)
    )
    p(f"    group {pgid} members {g}; forbidden groups {sorted(forbidden)} -> {'OK to signal' if ok else 'NOT SAFE'}")
    return ok


def verdict(t, ok, why):
    RESULTS[t] = ("PASS" if ok else "FAIL") + " - " + why
    p(f"  RESULT {t}: {RESULTS[t]}")
    if not ok:
        raise SystemExit("STOP")


def wait_exit(pid, timeout=180):
    t0 = time.time()
    while alive(pid) and time.time() - t0 < timeout:
        time.sleep(0.2)
    return not alive(pid)


def head(t):
    p("\n" + "=" * 100 + f"\n{t}")


# ---------- Jupyter kernel (real ipykernel started via jupyter_client, like the server does) ----------
from jupyter_client.manager import KernelManager


def kexec(kc, code, timeout=120):
    out = []
    kc.execute_interactive(
        code,
        timeout=timeout,
        output_hook=lambda m: out.append(m["content"].get("text", "")) if m["msg_type"] == "stream" else None,
    )
    return "".join(out)


JUPYTER_PGID = pstat(7)["pgid"] if pstat(7) and pstat(7)["comm"] == "jupyter-lab" else None
p(f"lock path {LOCK} inode {INODE}; jupyter-lab pid 7 pgid {JUPYTER_PGID}; lock free at start: {lock_free()}")
km = None
try:
    head("SETUP synthetic table lake.probe.w4_writes (through the launcher)")
    s = launch("setup", ["setup"])
    s.wait()
    show(s.lf)
    if not lines(s.lf, "SETUP DONE"):
        raise SystemExit("STOP")

    km = KernelManager(kernel_name="python3")
    km.start_kernel()
    kc = km.client()
    kc.start_channels()
    kc.wait_for_ready(timeout=60)
    kpid = km.provisioner.process.pid
    kpgid = pstat(kpid)["pgid"]
    p(f"\n  test kernel started: pid {kpid} pgid {kpgid}")
    FORBID = {1, JUPYTER_PGID, kpgid}

    # ------------------------------------------------------------------ RUN 1
    head("RUN 1 (terminal): T1a group, T2 inheritance, T6c/T6e self-check, T7 busy from Jupyter, T9 SIGTERM")
    r1 = launch("r1", ["write", "90"])
    wait_key(r1.lf, "SELF-CHECK")
    show(r1.lf)
    lp = r1.pid
    jvm, drv = jvm_and_driver(lp)
    p(f"    launcher {lp}, driver JVM {jvm}, Python driver {drv}")
    g = group(lp)
    head("T1a group (terminal launch)")
    p(f"    launcher pgid {pstat(lp)['pgid']} members {g}")
    verdict(
        "T1a",
        pstat(lp)["pgid"] == lp
        and lp not in FORBID
        and {x for x, _ in g} <= {lp, jvm, drv}
        and jvm in {x for x, _ in g},
        "own group led by the launcher; members only launcher/JVM/Python driver; not Jupyter's, the kernel's or tini's",
    )
    head("T2 JVM inherits the lock; Python driver does not")
    h = {x for x, _ in observe("r1 running")}
    verdict(
        "T2",
        lp in h and jvm in h and drv not in h and not lock_free(),
        f"holders launcher {lp} + JVM {jvm}; Python driver {drv} has no descriptor",
    )
    head("T6c forged token while r1 holds the lock")
    rc, out = plain_submit("t6c", ["write", "5"], {"KK_W4_TOKEN": "forged"})
    p("    " + (lines_ := [l for l in out if "SELF-CHECK" in l or "WRITE" in l]).__str__()[:400])
    verdict(
        "T6c",
        rc != 0 and any("token does not match" in l for l in out) and not any("WRITE" in l for l in out),
        f"refused (exit {rc}), no write",
    )
    head("T6e real token copied from the lock file, but not started by the launcher")
    real = json.loads(open(LOCK).read())["token"]
    rc, out = plain_submit("t6e", ["write", "5"], {"KK_W4_TOKEN": real})
    p("    " + str([l for l in out if "SELF-CHECK" in l or "WRITE" in l])[:500])
    verdict(
        "T6e",
        rc != 0 and any("no ancestor holds the lock" in l for l in out) and not any("WRITE" in l for l in out),
        f"refused (exit {rc}): token matched but no ancestor holds the lock",
    )
    head("T7 busy from Jupyter while the terminal job runs")
    javas_before = sorted(x["pid"] for x in allp() if x["comm"] == "java")
    out = kexec(
        kc,
        f"import subprocess,time\nt=time.time(); r=subprocess.run(['python','{L}','--origin','jupyter','--run','r7','--','write','5'],capture_output=True,text=True,timeout=60)\nprint('RC',r.returncode,'ELAPSED',round(time.time()-t,2)); print(r.stdout.strip()[-500:])",
    )
    javas_after = sorted(x["pid"] for x in allp() if x["comm"] == "java")
    p("    kernel output: " + out.strip().replace("\n", " | ")[:600])
    p(f"    java pids before {javas_before} after {javas_after}")
    rc7 = int(out.split()[1])
    el7 = float(out.split()[3])
    verdict(
        "T7",
        rc7 == 75 and "BUSY" in out and "SPAWNED" not in out and javas_before == javas_after and el7 < 5,
        f"exit 75 in {el7}s with owner details; no spark-submit started",
    )
    head("T9 SIGTERM to the launcher is forwarded to its group")
    if not verify_group(lp, {lp, jvm, drv}, FORBID):
        verdict("T9", False, "group check failed; no signal sent")
    w_before = last_write(r1.lf)
    t9 = time.time()
    p(f"  $ kill -TERM {lp}   (launcher only)")
    os.kill(lp, signal.SIGTERM)
    r1.wait(timeout=120)
    gone = wait_exit(jvm, 60)
    free_at = None
    for _ in range(40):
        if lock_free():
            free_at = round(time.time() - t9, 1)
            break
        time.sleep(0.25)
    show(r1.lf)
    observe("after T9")
    verdict(
        "T9",
        gone and free_at is not None and lines(r1.lf, "forwarding SIGTERM") and group(lp) == [],
        f"launcher forwarded SIGTERM; group gone; lock free {free_at}s after signal (last write before signal {w_before})",
    )

    head("T6a / T6b self-check with no launcher and no lock held")
    rc, out = plain_submit("t6a", ["write", "5"], {"KK_W4_TOKEN": "UNSET"})
    p("    " + str([l for l in out if "SELF-CHECK" in l])[:300])
    ok_a = rc != 0 and any("no launcher token" in l for l in out)
    rc2, out2 = plain_submit("t6b", ["write", "5"], {"KK_W4_TOKEN": "forged"})
    p("    " + str([l for l in out2 if "SELF-CHECK" in l])[:300])
    ok_b = rc2 != 0 and any("SELF-CHECK FAIL" in l for l in out2) and not any("WRITE" in l for l in out + out2)
    verdict("T6a", ok_a, f"plain spark-submit without token refused (exit {rc})")
    verdict("T6b", ok_b, f"forged token with no lock held refused (exit {rc2})")
    verdict("T6d", bool(lines(r1.lf, "SELF-CHECK PASS")), "launcher-started job passed the self-check (RUN 1)")

    # ------------------------------------------------------------------ RUN 2
    head("RUN 2 (terminal): T3 kill only the Python driver during writes")
    r2 = launch("r2", ["write", "90"])
    wait_key(r2.lf, "WRITE committed 2")
    lp = r2.pid
    jvm, drv = jvm_and_driver(lp)
    p(f"    launcher {lp}, JVM {jvm}, Python driver {drv} (comm {pstat(drv)['comm']}, parent {pstat(drv)['ppid']})")
    observe("before kill")
    t3 = time.time()
    p(f"  $ kill -9 {drv}   (Python driver only)")
    os.kill(drv, signal.SIGKILL)
    busy_seen, free_while_jvm = [], False
    while alive(jvm):
        if lock_free():
            free_while_jvm = True
        b = launch("r3busy", ["write", "5"])
        b.wait(timeout=60)
        busy_seen.append(b.returncode)
        observe(f"t+{time.time() - t3:.1f}s JVM alive={alive(jvm)}")
        time.sleep(0.5)
    jvm_exit = round(time.time() - t3, 1)
    r2.wait(timeout=60)
    free_after = lock_free()
    show(r2.lf)
    observe("after JVM exit")
    p(
        f"    JVM exited {jvm_exit}s after driver kill; launcher exit {r2.returncode}; busy attempts while JVM alive {busy_seen}"
    )
    T3_KILL = t3
    verdict(
        "T3",
        not free_while_jvm and busy_seen and all(c == 75 for c in busy_seen) and free_after,
        f"lock held until the JVM exited ({jvm_exit}s); every second launcher got BUSY; free afterwards",
    )

    # ------------------------------------------------------------------ RUN 3
    head("RUN 3 (terminal): T10 lock ownership after launcher termination (+T4, T8)")
    r3 = launch("r10", ["write", "40"])
    wait_key(r3.lf, "WRITE committed 2")
    lp = r3.pid
    jvm, drv = jvm_and_driver(lp)
    p(f"    launcher {lp}, JVM {jvm}, Python driver {drv}")
    h0 = observe("before launcher kill")
    w_kill = last_write(r3.lf)
    t10 = time.time()
    p(f"  $ kill -9 {lp}   (launcher only)")
    os.kill(lp, signal.SIGKILL)
    r3.wait()
    samples, busy10, i = [], [], 0
    while alive(jvm):
        h = observe(f"t+{time.time() - t10:4.1f}s launcher alive={alive(lp)} JVM alive=True")
        samples.append((h, lock_free(), proc_locks()))
        if i % 5 == 0:
            b = launch("r10busy", ["write", "5"])
            b.wait(timeout=60)
            busy10.append(b.returncode)
        i += 1
        time.sleep(1)
    jvm_gone = round(time.time() - t10, 1)
    free_after = [lock_free() for _ in range(3)]
    observe("after JVM exit")
    show(r3.lf, ("WRITE LOOP DONE",))
    holders_ok = all({x for x, _ in h} == {jvm} for h, _, _ in samples)
    never_free = all(not f for _, f, _ in samples)
    p(
        f"    samples while JVM alive: {len(samples)}; busy launcher codes {busy10}; JVM exited at t+{jvm_gone}s; free after exit {free_after}"
    )
    p(
        f"    /proc/locks pid while launcher dead: {sorted({x for _, _, pl in samples for x in pl})} (launcher was {lp}, JVM {jvm})"
    )
    verdict(
        "T10",
        holders_ok and never_free and busy10 and all(c == 75 for c in busy10) and all(free_after),
        f"after launcher kill, the JVM {jvm} alone held the lock in all {len(samples)} samples; every launcher BUSY; free only after JVM exit",
    )
    w_after = lines(r3.lf, "WRITE committed")
    verdict(
        "T4",
        alive(lp) is False and len(w_after) > int(w_kill) + 1 and bool(lines(r3.lf, "WRITE LOOP DONE")),
        f"job continued after launcher death (last write at kill {w_kill}, final {last_write(r3.lf)}); no second owner",
    )
    stale = sorted({x for _, _, pl in samples for x in pl})
    verdict(
        "T8",
        holders_ok,
        f"/proc/*/fd scan identified the JVM {jvm} as the holder; /proc/locks reported pid(s) {stale} "
        f"({'the dead launcher' if stale == [lp] else 'see samples'}); lslocks samples above",
    )

    # ------------------------------------------------------------------ RUN 4
    head("RUN 4 (Jupyter kernel): T1b group, T5 interrupt / restart / shutdown of the kernel during the job")
    lf4 = logf("r5")
    out = kexec(
        kc,
        f"import subprocess,os\np=subprocess.Popen(['python','{L}','--origin','jupyter','--run','r5','--','write','45'],stdout=open('{lf4}','w'),stderr=subprocess.STDOUT)\nprint('LAUNCHER',p.pid,'KPID',os.getpid(),'KPGID',os.getpgrp())",
    )
    p("    kernel output: " + out.strip())
    lp = int(out.split()[1])
    wait_key(lf4, "SELF-CHECK")
    show(lf4)
    jvm, drv = jvm_and_driver(lp)
    g = group(lp)
    p(f"    launcher {lp} pgid {pstat(lp)['pgid']} members {g}; kernel pgid {kpgid}; jupyter-lab pgid {JUPYTER_PGID}")
    verdict(
        "T1b",
        pstat(lp)["pgid"] == lp and lp not in FORBID and {x for x, _ in g} <= {lp, jvm, drv},
        "notebook-launched launcher has its own group, separate from the kernel and jupyter-lab",
    )
    checks = []
    for action in ("interrupt", "restart", "shutdown"):
        p(f"  $ kernel {action}")
        if action == "interrupt":
            km.interrupt_kernel()
        elif action == "restart":
            km.restart_kernel(now=True)
        else:
            kc.stop_channels()
            km.shutdown_kernel(now=True)
        time.sleep(3)
        st = (alive(lp), alive(jvm), lock_free(), last_write(lf4))
        checks.append(st)
        observe(f"after kernel {action}: launcher alive={st[0]} JVM alive={st[1]} last write={st[3]}")
    km = None
    wait_exit(jvm, 120)
    r_free = lock_free()
    show(lf4, ("WRITE LOOP DONE", "CHILD EXITED"))
    verdict(
        "T5",
        all(a and b and not f for a, b, f, _ in checks) and bool(lines(lf4, "WRITE LOOP DONE")) and r_free,
        "job kept running and kept the lock through interrupt, restart and shutdown; completed; lock free afterwards",
    )

    head("INFO commits after the Python driver was killed in T3")
    sn = launch("snap", ["snapshots", str(T3_KILL)])
    sn.wait()  # read-only: the launcher holds the lock briefly, harmless
    show(sn.lf, ("SNAPSHOTS",))
except SystemExit as e:
    p(f"\n*** STOPPED: {e} ***")
except Exception as e:
    p(f"\n*** STOPPED on error: {type(e).__name__}: {e} ***")
finally:
    if km:
        try:
            kc.stop_channels()
            km.shutdown_kernel(now=True)
        except Exception:
            pass
    head("TEARDOWN (through the launcher)")
    td = launch("teardown", ["teardown"])
    td.wait()
    show(td.lf)
    observe("final")
    head("SUMMARY")
    for k in sorted(RESULTS, key=lambda x: (int(x[1:].rstrip("abcde")), x)):
        p(f"  {k}: {RESULTS[k]}")
