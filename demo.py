from message_buffer import MessageBuffer
from crypto_stub import CryptoStub

buffer = MessageBuffer()   # cria messages.log automaticamente
crypto = CryptoStub()

def callback(msg, producer):
    print("  RECEBIDO | de={} ts={} msg={}".format(
          producer, msg['timestamp'], msg['raw']))

buffer.register_client("Alice", callback)
buffer.register_client("Bob",   callback)
buffer.register_client("Carol", callback)

buffer.join_channel("Bob",   "noticias")
buffer.join_channel("Carol", "noticias")

print("\n=== UNICAST ===")
buffer.send_unicast("Alice", "Bob", "Oi Bob!", crypto)

print("\n=== MULTICAST ===")
buffer.send_multicast("Alice", "noticias", "Noticia!", crypto)

print("\n=== BROADCAST ===")
buffer.send_broadcast("Carol", "Ola a todos!", crypto)

print("\n=== LOG gerado em messages.log ===")
with open("messages.log") as f:
    print(f.read())