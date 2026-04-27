__author__ = 'Integrated'

import sys
import socket
import threading

from ServerWorker_integrated import ServerWorker, shared_buffer, shared_crypto


class Server:

    def main(self):
        try:
            SERVER_PORT = 25000
        except:
            print("[Usage: Server.py Server_port]\n")

        rtspSocket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        rtspSocket.bind(('', SERVER_PORT))
        print("RTSP Listening for incoming requests on port {}...".format(SERVER_PORT))
        rtspSocket.listen(5)

        # Registra o próprio servidor como cliente no buffer para broadcast geral
        shared_buffer.register_client(
            "server",
            lambda msg, prod: print("[SERVER_MSG] de={} | ts={} | {}".format(
                prod, msg['timestamp'], msg['raw']))
        )

        while True:
            clientInfo = {}
            clientInfo['rtspSocket'] = rtspSocket.accept()
            addr = clientInfo['rtspSocket'][1]
            print("\n[SERVER] Nova conexão de: {}:{}".format(addr[0], addr[1]))

            # Notifica broadcast que novo cliente conectou
            shared_buffer.send_broadcast(
                producer="server",
                content="NEW_CLIENT_CONNECTED:{}:{}".format(addr[0], addr[1]),
                crypto=shared_crypto
            )

            ServerWorker(clientInfo).run()


# Program Start Point
if __name__ == "__main__":
    (Server()).main()