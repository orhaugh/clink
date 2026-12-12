"""Loopback-only isolation for every process a build runs, proven first.

A build's Coordinator, Worker and CLI talk to each other over 127.0.0.1 and
must reach nothing else. On macOS each process runs under sandbox-exec with
clink_audit.isolation's loopback profile, which the host's loopback serves for
all of them. On Linux a network namespace is per process, so separately
wrapped processes could not reach each other: there the gate re-executes
itself once inside a new user and network namespace with only `lo` up
(`unshare -rn`, then netns_exec.py brings `lo` up), and everything it starts
shares it. A process already in a namespace whose only interface is `lo`
(a container started with `--network none`) needs no re-execution: the
namespace is the mechanism, and the same probes prove it.

Proof, before any build runs: a connection to 192.0.2.1 (TEST-NET-1, which no
network answers) is attempted without the isolation and must not be denied,
and under it must be denied before a packet leaves (EPERM or EACCES from the
sandbox, ENETUNREACH in the namespace); and two sockets on 127.0.0.1 must
connect under it. The states are clink_audit.isolation's: enforced,
unavailable, not-enforced, inconclusive. Only enforced lets a build run.

A SQL job names endpoints of its own, and one of them may be on loopback (a
tunnel to the cluster it runs against). So a SQL job's runs are narrowed
further, to the ports of the check's own services: narrowed(ports) is the
wrap for a process that may connect to those loopback ports and nothing
else. Under sandbox-exec that is a profile naming each port, and
prove_narrowing() shows it holds: of two listeners on 127.0.0.1, both
answering without it, the one named is reached under it and the other is
denied. In a namespace there is no such profile and narrowed() is the wrap
itself: a process can connect to anything that listens on the namespace's
loopback. In a namespace the gate made, that is only what the gate started.
In one it was started in (a container with no network), it is also whatever
else runs in that container, a server the caller started there included.
So the gate does not reason from the mechanism: reach() says what a process
under a wrap comes to when it connects to each of a list of endpoints, and
the gate asks it of every endpoint the SQL itself names before a build's
cluster starts.
"""

import os
import platform as _platform
import shutil
import subprocess
import sys

from ..isolation import (_CONNECT_OUT, _DENIED, _LOOPBACK_PAIR, LoopbackIsolation,
                         loopback_ports_profile)

# What a connection comes to when it is denied before a packet leaves: by the
# sandbox (EPERM, EACCES) or for want of any interface but lo (ENETUNREACH).
DENIED = frozenset(_DENIED)

NETNS_ENV = "CLINK_UPGRADE_NETNS"
OUTSIDE_ENV = "CLINK_UPGRADE_OUTSIDE_CONNECT"


# Prints, for each host:port argument, what a connection to it came to.
_REACH = """
import errno, socket, sys
for target in sys.argv[1:]:
    host, _, port = target.rpartition(":")
    try:
        infos = socket.getaddrinfo(host.strip("[]"), int(port), type=socket.SOCK_STREAM)
    except (OSError, ValueError):
        print(target, "unresolvable", "-")
        continue
    seen = []
    for family, kind, proto, _, addr in infos:
        s = socket.socket(family, kind, proto)
        s.settimeout(1.5)
        try:
            s.connect(addr)
            seen.append(("connected", addr[0]))
        except socket.timeout:
            seen.append(("timeout", addr[0]))
        except OSError as e:
            seen.append((errno.errorcode.get(e.errno, str(e.errno)), addr[0]))
        finally:
            s.close()
    order = ["connected", "timeout"]
    seen.sort(key=lambda x: order.index(x[0]) if x[0] in order else len(order))
    print(target, seen[0][0], seen[0][1])
"""


def _run(argv):
    try:
        return subprocess.run(argv, capture_output=True, text=True, timeout=20).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ""


class RunIsolation:
    def __init__(self, platform=None, inner=None, sysnet="/sys/class/net"):
        self._platform = platform or _platform.system()
        self._inner = inner  # a test passes its own (e.g. LoopbackIsolation(wrapper=[...]))
        self._sysnet = sysnet
        self.state = ""
        self.detail = ""
        self.mechanism = ""
        self._wrap = None

    def already_loopback_only(self):
        """Linux: this process's network namespace has no interface but lo,
        as in a container started with --network none."""
        try:
            return self._platform == "Linux" and sorted(os.listdir(self._sysnet)) == ["lo"]
        except OSError:
            return False

    def needs_reexec(self):
        """On Linux, outside a loopback-only namespace: the caller must
        re-execute itself under reexec_argv() before establishing anything."""
        return (self._inner is None and self._platform == "Linux"
                and os.environ.get(NETNS_ENV) != "1" and not self.already_loopback_only())

    def reexec_argv(self, argv):
        """The command that re-executes `argv` in a new user and network
        namespace with loopback up (netns_exec.py sets it up; no `ip` is
        needed)."""
        unshare = shutil.which("unshare")
        if not unshare:
            return None
        helper = os.path.join(os.path.dirname(os.path.abspath(__file__)), "netns_exec.py")
        return [unshare, "-rn", sys.executable, "-I", helper, "--"] + list(argv)

    def outside_probe(self):
        return _run([sys.executable, "-I", "-c", _CONNECT_OUT])

    def establish(self):
        if self._inner is not None or self._platform != "Linux":
            iso = self._inner or LoopbackIsolation(platform=self._platform)
            iso.establish()
            self.state, self.detail, self.mechanism = iso.state, iso.detail, iso.mechanism
            self._wrap = iso.wrap if iso.enforced else None
            return self.state
        if os.environ.get(NETNS_ENV) != "1" and self.already_loopback_only():
            # The environment is the mechanism: there is no interface to reach
            # anything but loopback through, which is itself what is checked,
            # and the connection must be refused before a packet leaves.
            self.mechanism = "this process's network namespace, whose only interface is lo"
            inside = _run([sys.executable, "-I", "-c", _CONNECT_OUT])
            pair = _run([sys.executable, "-I", "-c", _LOOPBACK_PAIR])
            if pair != "ok":
                self.state, self.detail = "unavailable", "loopback does not work in this namespace"
            elif inside not in _DENIED:
                self.state = "not-enforced"
                self.detail = "a connection to 192.0.2.1 was %s here" % (inside or "not attempted")
            else:
                self.state = "enforced"
                self.detail = ("%s: %s lists only lo, a connection to 192.0.2.1 was %s, and "
                               "loopback works" % (self.mechanism, self._sysnet, inside))
                self._wrap = list
            return self.state
        self.mechanism = "one user and network namespace for the whole run, lo up"
        if os.environ.get(NETNS_ENV) != "1":
            self.state = "unavailable"
            self.detail = "the gate is not running inside its network namespace"
            return self.state
        plain = os.environ.get(OUTSIDE_ENV, "")
        inside = _run([sys.executable, "-I", "-c", _CONNECT_OUT])
        pair = _run([sys.executable, "-I", "-c", _LOOPBACK_PAIR])
        if pair != "ok":
            self.state = "unavailable"
            self.detail = "loopback does not work inside the namespace"
        elif plain == "" or plain in _DENIED:
            self.state = "inconclusive"
            self.detail = ("a connection to 192.0.2.1 was already %s outside the namespace"
                           % (plain or "not attempted"))
        elif inside not in _DENIED:
            self.state = "not-enforced"
            self.detail = "a connection to 192.0.2.1 was %s inside the namespace" % (inside or "not attempted")
        else:
            self.state = "enforced"
            self.detail = ("%s: a connection to 192.0.2.1 was %s outside and %s inside, and "
                           "loopback works inside" % (self.mechanism, plain, inside))
            self._wrap = list
        return self.state

    @property
    def enforced(self):
        return self.state == "enforced"

    def wrap(self, argv):
        if not self.enforced:
            raise RuntimeError("isolation is %s: %s" % (self.state or "not established", self.detail))
        return self._wrap(list(argv))

    # ---- narrowing to named loopback ports ----------------------------------------

    @property
    def narrows(self):
        """Whether narrowed() is a boundary of its own here (sandbox-exec), or
        the isolation already is (a namespace whose loopback is the run's)."""
        return (self._inner is None and self._platform == "Darwin"
                and bool(shutil.which("sandbox-exec")))

    def narrowed(self, ports):
        """The wrap for a process that may connect to these loopback ports and
        to nothing else."""
        if not self.enforced:
            raise RuntimeError("isolation is %s: %s" % (self.state or "not established", self.detail))
        if not self.narrows:
            return self._wrap
        prefix = [shutil.which("sandbox-exec"), "-p", loopback_ports_profile(ports)]
        return lambda argv: prefix + list(argv)

    def reach(self, wrap, endpoints):
        """What a process under `wrap` comes to when it connects to each of
        `endpoints` ("host:port"): {endpoint: (outcome, address)}, the outcome
        "connected", "timeout", "unresolvable" or an errno name."""
        if not endpoints:
            return {}
        out = {}
        text = _run(wrap([sys.executable, "-I", "-c", _REACH] + list(endpoints)))
        for line in text.split("\n"):
            parts = line.split()
            if len(parts) == 3:
                out[parts[0]] = (parts[1], parts[2])
        return out

    def prove_narrowing(self):
        """(proven, detail): that narrowed() holds here. Where the isolation
        is a namespace there is nothing to narrow, and the detail says so."""
        if not self.enforced:
            return False, "isolation is %s" % (self.state or "not established")
        if not self.narrows:
            return True, ("the run's loopback is its own namespace's" if self._inner is None
                          else "the test's own wrapper")
        import socket
        named, other = socket.socket(), socket.socket()
        try:
            for s in (named, other):
                s.bind(("127.0.0.1", 0))
                s.listen(4)
            a, b = ("127.0.0.1:%d" % s.getsockname()[1] for s in (named, other))
            plain = self.reach(list, [a, b])
            under = self.reach(self.narrowed([named.getsockname()[1]]), [a, b])
        finally:
            named.close()
            other.close()
        got = (plain.get(a, ("",))[0], plain.get(b, ("",))[0],
               under.get(a, ("",))[0], under.get(b, ("",))[0])
        if got[0] != "connected" or got[1] != "connected":
            return False, "two loopback listeners did not both answer without the narrowing (%s, %s)" % got[:2]
        if got[2] != "connected" or got[3] not in _DENIED:
            return False, ("under a profile naming one of two loopback listeners, the one named "
                           "was %s and the other %s" % (got[2] or "not tried", got[3] or "not tried"))
        return True, ("of two loopback listeners that both answered without it, a profile naming "
                      "one reached it and was denied the other (%s)" % got[3])
