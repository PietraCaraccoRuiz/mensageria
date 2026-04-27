import threading
from datetime import datetime


class MessageLogger:
    def __init__(self, filepath="messages.log"):
        self._filepath = filepath
        self._lock = threading.Lock()

    def _write(self, line):
        with self._lock:
            with open(self._filepath, "a") as f:
                f.write(line + "\n")

    def log_produced(self, producer, target, ts, content):
        line = ("[PRODUCED] ts={} | from={} | to={} | time={} | msg={}".format(
            ts, producer, target, datetime.now().isoformat(), content))
        self._write(line)

    def log_consumed(self, consumer, producer, ts, content):
        line = ("[CONSUMED] ts={} | consumer={} | from={} | time={} | msg={}".format(
            ts, consumer, producer, datetime.now().isoformat(), content))
        self._write(line)