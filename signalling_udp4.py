import asyncio
import json

class SignallingProtocol(asyncio.DatagramProtocol):
    members = {"clientAddress": None, "serverAddress": None}

    def __init__(self):
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport
        print("Signaling server is ready.")

    def datagram_received(self, data, addr):
        message = data.decode()
        print(f"Received {message} from {addr}")

        if message == "REGISTER CLIENT":
            self.register_client(addr)

        elif message == "REGISTER SERVER":
            self.register_server(addr)

        else:
            asyncio.ensure_future(self.handle_message(data, addr))

    def register_client(self, addr):
        self.members["clientAddress"] = addr
        print(f"Client registered at {addr}")
        self.transport.sendto("ACK".encode(), addr)

    def register_server(self, addr):
        self.members["serverAddress"] = addr
        print(f"Server registered at {addr}")
        self.transport.sendto("ACK".encode(), addr)

        # Avisar al cliente cuando el servidor esté listo
        if self.members["clientAddress"]:
            self.transport.sendto("GO AHEAD".encode(), self.members["clientAddress"])

    async def handle_message(self, data, addr):
        try:
            json_message = json.loads(data.decode())
            print("JSON received:", json_message)
        except ValueError:
            print("Invalid JSON")
            return

        kind = json_message.get("type")
        if kind == "answer":
            self.send_to_client(data)
        elif kind == "offer":
            self.send_to_server(data)
        elif kind == "bye":
            self.handle_bye(data)

    def send_to_client(self, data):
        if self.members["clientAddress"]:
            print(f"Forwarding 'answer' to client {self.members['clientAddress']}")
            self.transport.sendto(data, self.members["clientAddress"])

    def send_to_server(self, data):
        if self.members["serverAddress"]:
            print(f"Forwarding 'offer' to server {self.members['serverAddress']}")
            self.transport.sendto(data, self.members["serverAddress"])

    def handle_bye(self, data):
        print("Received 'BYE', resetting client connection.")
        # Reinicia solo la dirección del cliente
        self.members["clientAddress"] = None
        if self.members["serverAddress"]:
            self.transport.sendto(data, self.members["serverAddress"])

    def error_received(self, exc):
        print(f"Error received: {exc}")


async def main():
    print("Starting UDP signaling server...")

    loop = asyncio.get_running_loop()
    transport, protocol = await loop.create_datagram_endpoint(
        lambda: SignallingProtocol(),
        local_addr=("127.0.0.1", 9999),
    )

    try:
        await asyncio.sleep(3600)  # Servir durante 1 hora
    except asyncio.CancelledError:
        print("Server stopped manually.")
    finally:
        transport.close()
        print("Server has been shut down.")


if __name__ == "__main__":
    asyncio.run(main())
