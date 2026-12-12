"""Untrained comparators. Only the experiment scripts import the external twin."""

from replica.streams import CREATE, GROUPS, ID_ERROR, PENDING, RANGE, Rules, Stream, pair
from replica.wire import error

# A direct reading of documented redelivery counter semantics, including deleted payloads.
SPEC = Rules(True, True, True, True, True, True, True, True, True, True)


class Handwritten:
    """Independent ordered queue, explicit ownership and de-duplication, eager cleanup."""

    def __init__(self):
        self.q = {}
        self.unacked = {}
        self.cursor = self.last = "0-0"

    def send(self, cmd):
        if cmd == CREATE:
            return "OK"
        if cmd == PENDING:
            return [[i, *[owner, 0, n]] for i, (owner, n) in self.unacked.items()]
        if cmd == GROUPS:
            return self.cursor
        if cmd == RANGE:
            return [[i, ["job", value]] for i, value in self.q.items()]
        if cmd[0] == "XADD":
            key = cmd[2]
            if key.endswith("*"):
                ms, seq = pair(self.last)
                t = int(key[:-2])
                key = f"{t}-{seq + 1 if ms == t else 0}"
            if pair(key) <= pair(self.last):
                return ID_ERROR.copy()
            self.q[key] = cmd[4]
            self.last = key
            return key
        if cmd[0] == "XDEL":
            self.unacked.pop(cmd[2], None)
            return int(self.q.pop(cmd[2], None) is not None)
        if cmd[0] == "XACK":
            return int(self.unacked.pop(cmd[3], None) is not None)
        assert cmd[0] == "XREADGROUP"
        who, new = cmd[3], cmd[-1] == ">"
        if new:
            keys = [k for k in self.q if pair(k) > pair(self.cursor)]
            if not keys:
                return None
        else:
            keys = [k for k, (owner, _) in self.unacked.items() if owner == who]
        result = []
        for key in keys[: int(cmd[5])]:
            if new:
                self.cursor = key
            if not new or "NOACK" not in cmd:
                self.unacked[key] = (who, self.unacked.get(key, (who, 0))[1] + 1)
            result.append([key, ["job", self.q[key]]])
        return [["jobs", result]]


class StrongTwin:
    """Run unmodified fakeredis with its Valkey adapter. Disable only client reply formatting."""

    def __init__(self):
        import fakeredis
        import redis
        import valkey

        if (fakeredis.__version__, valkey.__version__, redis.__version__) != (
            "2.41.0",
            "6.2.0",
            "7.4.1",
        ):
            raise RuntimeError("install the pinned benchmark dependencies")
        self.client = fakeredis.FakeValkey(version=(8, 1, 13), protocol=2, decode_responses=True)
        self.client.response_callbacks.clear()
        self.response_error = valkey.exceptions.ResponseError

    def send(self, cmd):
        try:
            value = self.client.execute_command(*cmd)
        except self.response_error as exc:
            return error(str(exc))
        if cmd == GROUPS:
            return dict(zip(value[0][::2], value[0][1::2], strict=True))["last-delivered-id"]
        return value


BASELINES = {"spec": lambda: Stream(SPEC), "handwritten": Handwritten, "fakeredis": StrongTwin}
