"""Exercise valkey-py over a real RESP2 stream with its stock parser and connection pool."""

import argparse

import valkey

from replica import Replica


def verify(db, factory):
    zero, one = factory(0), factory(1)
    try:
        assert zero.ping() and one.ping()
        for c in (zero, one):
            assert c.time() == (1, 0)
            assert c.xgroup_create("jobs", "team", id="0", mkstream=True)
            assert c.xadd("jobs", {"job": "parcel"}) == "1000-0"
        assert zero.xreadgroup("team", "worker", {"jobs": ">"}, count=1)[0][1][0][0] == "1000-0"
        assert zero.execute_command("REPLICA", "ADVANCE", 70) == 1070
        assert zero.xpending_range("jobs", "team", "-", "+", 10)[0]["time_since_delivered"] == 70
        assert zero.xdel("jobs", "1000-0") == 1
        assert zero.xreadgroup("team", "worker", {"jobs": "0"}, count=1)[0][1][0][1] == {}
        assert zero.xpending_range("jobs", "team", "-", "+", 10)[0]["times_delivered"] == 1
        assert zero.xack("jobs", "team", "1000-0") == 1
        assert zero.xpending("jobs", "team")["pending"] == 0
        assert zero.execute_command("REPLICA", "RESET") == "OK"
        assert zero.time() == one.time() == (1, 0)
        assert zero.xrange("jobs") == []
        assert len(one.xrange("jobs")) == 1
        assert zero.xadd("jobs", {"job": "retry"}) == "1000-0"
        assert one.xadd("jobs", {"job": "retry"}) == "1000-1"
    finally:
        for c in (zero, one):
            c.connection_pool.disconnect()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--tcp", action="store_true")
    args = p.parse_args()
    db = Replica()

    class PairConnection(valkey.Connection):
        def _connect(self):
            return db.connect()

    if args.tcp:
        with db.listen() as (host, port):
            verify(
                db,
                lambda n: valkey.Valkey(
                    host=host, port=port, db=n, protocol=2, decode_responses=True
                ),
            )
    else:
        verify(
            db,
            lambda n: valkey.Valkey(
                connection_pool=valkey.ConnectionPool(
                    connection_class=PairConnection, protocol=2, db=n, decode_responses=True
                )
            ),
        )
    print("valkey-py", valkey.__version__, "TCP" if args.tcp else "socket pair", "passed")


if __name__ == "__main__":
    main()
