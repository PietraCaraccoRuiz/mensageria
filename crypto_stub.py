class CryptoStub:
    def encrypt(self, text):
        return f"ENC({text})"

    def decrypt(self, text):
        return text.replace("ENC(", "").replace(")", "")