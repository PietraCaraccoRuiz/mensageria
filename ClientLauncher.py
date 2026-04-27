__author__ = 'Tibbers'
import sys
from Tkinter import Tk
from Client import Client

if __name__ == "__main__":
	try:
		#serverAddr = sys.argv[1]
		serverAddr = 'localhost'
		#serverPort = sys.argv[2]
		serverPort = 25000
		#rtpPort = sys.argv[3]
		rtpPort = 25000
		#fileName = sys.argv[4]
		fileName = 'movie.Mjpeg'
	except:
		print "[Usage: ClientLauncher.py Server_name Server_port RTP_port Video_file]\n"

	root = Tk()

	# Create a new client
	#app = Client(root, serverAddr, serverPort, rtpPort, fileName)
	app = Client(root,serverAddr,serverPort,rtpPort,fileName)
	#app.master.title("RTPClient")
	app.master.title("RTPClient")
	root.mainloop()
