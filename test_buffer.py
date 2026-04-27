import unittest
import threading
import os
import time

from message_buffer import MessageBuffer
from lamport_clock import LamportClock
from crypto_stub import CryptoStub
from logger import MessageLogger


class TestLamportClock(unittest.TestCase):

    def test_tick_increments(self):
        """TC-L1: Tick sempre incrementa o relógio."""
        clock = LamportClock()
        t1 = clock.tick()
        t2 = clock.tick()
        self.assertGreater(t2, t1)

    def test_update_takes_max(self):
        """TC-L2: Update usa max(local, recebido) + 1."""
        clock = LamportClock()
        clock.tick()  # local = 1
        result = clock.update(10)  # deve ficar 11
        self.assertEqual(result, 11)

    def test_update_local_wins(self):
        """TC-L3: Se local maior, update ainda incrementa."""
        clock = LamportClock()
        for _ in range(5):
            clock.tick()  # local = 5
        result = clock.update(2)  # max(5,2)+1 = 6
        self.assertEqual(result, 6)


class TestMessageBuffer(unittest.TestCase):

    def setUp(self):
        self.buffer = MessageBuffer(log_filepath="test_messages.log")
        self.crypto = CryptoStub()
        self.received = []  # lista compartilhada para capturar entregas

        def make_callback(name):
            def cb(msg, producer):
                self.received.append({
                    "consumer": name,
                    "producer": producer,
                    "ts": msg["timestamp"],
                    "content": msg["raw"]
                })
            return cb

        self.buffer.register_client("Alice", make_callback("Alice"))
        self.buffer.register_client("Bob",   make_callback("Bob"))
        self.buffer.register_client("Carol", make_callback("Carol"))

        self.buffer.join_channel("Bob",   "noticias")
        self.buffer.join_channel("Carol", "noticias")

    def tearDown(self):
        if os.path.exists("test_messages.log"):
            os.remove("test_messages.log")

    def test_TC01_unicast_delivery(self):
        """TC01: Unicast entrega somente ao destinatário correto."""
        self.buffer.send_unicast("Alice", "Bob", "Oi Bob!", self.crypto)

        bob_msgs   = [r for r in self.received if r["consumer"] == "Bob"]
        carol_msgs = [r for r in self.received if r["consumer"] == "Carol"]

        self.assertEqual(len(bob_msgs), 1,   "Bob deve receber exatamente 1 mensagem")
        self.assertEqual(len(carol_msgs), 0, "Carol não deve receber nada")
        self.assertEqual(bob_msgs[0]["producer"], "Alice")
        self.assertEqual(bob_msgs[0]["content"],  "Oi Bob!")
        print("TC01 PASS — Unicast Alice->Bob ok")

    def test_TC02_multicast_only_channel_members(self):
        """TC02: Multicast entrega só para membros do canal."""
        self.buffer.send_multicast("Alice", "noticias", "Noticia!", self.crypto)

        bob_msgs   = [r for r in self.received if r["consumer"] == "Bob"]
        carol_msgs = [r for r in self.received if r["consumer"] == "Carol"]
        alice_msgs = [r for r in self.received if r["consumer"] == "Alice"]

        self.assertEqual(len(bob_msgs),   1, "Bob (membro) deve receber")
        self.assertEqual(len(carol_msgs), 1, "Carol (membro) deve receber")
        self.assertEqual(len(alice_msgs), 0, "Alice (produtora) não deve receber")
        print("TC02 PASS — Multicast canal 'noticias' ok")

    def test_TC03_broadcast_all_except_producer(self):
        """TC03: Broadcast chega a todos exceto o produtor."""
        self.buffer.send_broadcast("Carol", "Ola a todos!", self.crypto)

        alice_msgs = [r for r in self.received if r["consumer"] == "Alice"]
        bob_msgs   = [r for r in self.received if r["consumer"] == "Bob"]
        carol_msgs = [r for r in self.received if r["consumer"] == "Carol"]

        self.assertEqual(len(alice_msgs), 1, "Alice deve receber")
        self.assertEqual(len(bob_msgs),   1, "Bob deve receber")
        self.assertEqual(len(carol_msgs), 0, "Carol (produtora) não deve receber")
        print("TC03 PASS — Broadcast ok")

    def test_TC04_timestamps_are_ordered(self):
        """TC04: Timestamps de Lamport são sempre crescentes."""
        self.buffer.send_unicast("Alice", "Bob",   "msg1", self.crypto)
        self.buffer.send_unicast("Alice", "Bob",   "msg2", self.crypto)
        self.buffer.send_unicast("Alice", "Carol", "msg3", self.crypto)

        bob_msgs = [r for r in self.received if r["consumer"] == "Bob"]
        self.assertEqual(len(bob_msgs), 2)
        self.assertLess(bob_msgs[0]["ts"], bob_msgs[1]["ts"],
                        "Timestamps devem ser crescentes")
        print("TC04 PASS — Ordenação Lamport ok")

    def test_TC05_crypto_encrypts_in_buffer(self):
        """TC05: Conteúdo armazenado no buffer está cifrado; raw preserva original."""
        self.buffer.send_unicast("Alice", "Bob", "segredo", self.crypto)

        # Verifica no buffer interno
        stored = self.buffer._buffer[-1]
        self.assertNotEqual(stored["content"], "segredo",
                            "Conteúdo cifrado não deve ser igual ao original")
        self.assertEqual(stored["raw"], "segredo",
                         "Campo raw deve preservar o original")

        # Callback recebeu o raw correto
        bob_msgs = [r for r in self.received if r["consumer"] == "Bob"]
        self.assertEqual(bob_msgs[0]["content"], "segredo")
        print("TC05 PASS — Criptografia no buffer ok")

    def test_TC06_log_file_written(self):
        """TC06: Log registra PRODUCED e CONSUMED com produtor e consumidor."""
        self.buffer.send_unicast("Alice", "Bob", "log_test", self.crypto)

        self.assertTrue(os.path.exists("test_messages.log"),
                        "Arquivo de log deve existir")
        with open("test_messages.log") as f:
            content = f.read()

        self.assertIn("[PRODUCED]", content)
        self.assertIn("[CONSUMED]", content)
        self.assertIn("from=Alice", content)
        self.assertIn("consumer=Bob", content)
        self.assertIn("log_test", content)
        print("TC06 PASS — Log gerado corretamente")

    def test_TC07_thread_safety(self):
        """TC07: Múltiplos produtores simultâneos sem deadlock ou perda."""
        errors = []

        def producer(name, target, n):
            for i in range(n):
                try:
                    self.buffer.send_unicast(name, target,
                                             "{}_msg{}".format(name, i),
                                             self.crypto)
                except Exception as e:
                    errors.append(str(e))

        threads = [
            threading.Thread(target=producer, args=("Alice", "Bob",   5)),
            threading.Thread(target=producer, args=("Carol", "Bob",   5)),
            threading.Thread(target=producer, args=("Alice", "Carol", 5)),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(errors, [], "Nenhum erro em produção concorrente")
        bob_msgs = [r for r in self.received if r["consumer"] == "Bob"]
        self.assertEqual(len(bob_msgs), 10,
                         "Bob deve ter recebido 10 mensagens (5+5)")
        print("TC07 PASS — Thread-safety ok ({} msgs recebidas)".format(
            len(self.received)))

    def test_TC08_unknown_target_does_not_crash(self):
        """TC08: Unicast para cliente não registrado não lança exceção."""
        try:
            self.buffer.send_unicast("Alice", "Zé_Desconhecido",
                                     "mensagem perdida", self.crypto)
            print("TC08 PASS — Destinatário inexistente tratado silenciosamente")
        except Exception as e:
            self.fail("Lançou exceção para destinatário inexistente: {}".format(e))


if __name__ == "__main__":
    unittest.main(verbosity=2)