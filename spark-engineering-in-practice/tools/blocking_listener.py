"""Test listener for ex01 n18 (checker test, not Spark).

Accepts TCP connections on 127.0.0.1 and never answers, so every REST request
of the scratch copy ends at its own timeout. Prints `LISTENING <port>` and runs
until it is terminated by the notebook.
"""
import socket
import sys
import time

srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", 0))
srv.listen(64)
print("LISTENING %d" % srv.getsockname()[1])
sys.stdout.flush()
held = []
while True:
    conn, _ = srv.accept()
    held.append(conn)  # keep the connection open; never send a byte
    time.sleep(0.01)
