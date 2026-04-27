import threading
from lamport_clock import LamportClock
from logger import MessageLogger


class MessageBuffer:
    def __init__(self, log_filepath="messages.log"):
        self._lock = threading.Lock()
        self._clients = {}
        self._channels = {}
        self._buffer = []
        self._clock = LamportClock()
        self._logger = MessageLogger(filepath=log_filepath)

    def register_client(self, name, callback):
        with self._lock:
            self._clients[name] = callback
            print("[BUFFER] Cliente '{}' registrado.".format(name))

    def join_channel(self, client_name, channel):
        with self._lock:
            if channel not in self._channels:
                self._channels[channel] = set()
            self._channels[channel].add(client_name)
            print("[BUFFER] '{}' entrou no canal '{}'.".format(client_name, channel))

    def send_unicast(self, producer, target, content, crypto=None):
        ts = self._clock.tick()
        msg = self._build_message(producer, content, ts, crypto)
        with self._lock:
            self._buffer.append(msg)
        self._logger.log_produced(producer, target, ts, content)
        self._deliver(target, msg, producer)

    def send_multicast(self, producer, channel, content, crypto=None):
        ts = self._clock.tick()
        msg = self._build_message(producer, content, ts, crypto)
        with self._lock:
            self._buffer.append(msg)
            members = set(self._channels.get(channel, set()))
        self._logger.log_produced(producer, "canal:{}".format(channel), ts, content)
        for member in members:
            if member != producer:
                self._deliver(member, msg, producer)

    def send_broadcast(self, producer, content, crypto=None):
        ts = self._clock.tick()
        msg = self._build_message(producer, content, ts, crypto)
        with self._lock:
            self._buffer.append(msg)
            names = list(self._clients.keys())
        self._logger.log_produced(producer, "BROADCAST", ts, content)
        for name in names:
            if name != producer:
                self._deliver(name, msg, producer)

    def _build_message(self, producer, content, ts, crypto):
        payload = crypto.encrypt(content) if crypto else content
        return {
            "producer": producer,
            "content": payload,
            "timestamp": ts,
            "raw": content
        }

    def _deliver(self, target, msg, producer):
        ts_consume = self._clock.tick()
        with self._lock:
            callback = self._clients.get(target)
        if callback:
            callback(msg, producer)
            self._logger.log_consumed(target, producer, ts_consume, msg["raw"])