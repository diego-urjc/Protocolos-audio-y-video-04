import asyncio
import json

class SignallingProtocol(asyncio.DatagramProtocol):
    def __init__(self):
        self.members = []  # Lista para almacenar información de servidores y clientes
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport
        print("Signaling server is ready.")

    def datagram_received(self, data, addr):
        message = data.decode()

        if message.startswith("REGISTER SERVER"):
            name = message.replace("REGISTER SERVER ", "").strip()
            self.register_server(addr, name)

        elif message == "REGISTER CLIENT":
            self.register_client(addr)

        else:
            asyncio.ensure_future(self.handle_message(data, addr))

    def register_server(self, addr, name):
        # Verifica si el servidor ya está registrado
        existing_server = next((m for m in self.members if m.get("serverAddress") == addr), None)
        if existing_server:
            print(f"Server at {addr} is already registered.")
            existing_server["name"] = name
        else:
            self.members.append({"serverAddress": addr, "name": name})
            print(f"Server registered: {name} at {addr}")

        self.transport.sendto("ACK".encode(), addr)

    def register_client(self, addr):
        # Verifica si el cliente ya está registrado
        existing_client = next((m for m in self.members if m.get("clientAddress") == addr), None)
        if existing_client:
            print(f"Client at {addr} is already registered.")
        else:
            self.members.append({"clientAddress": addr})
            print(f"Client registered at {addr}")

        self.transport.sendto("ACK".encode(), addr)

    async def handle_message(self, data, addr):
        try:
            json_message = json.loads(data.decode())
            print(f"Received JSON: {json_message}")

            name_connected = json_message.get("name")  # Nombre del servidor solicitado
            if name_connected:
                print(
                    f"Connecting client {addr} to server with name '{name_connected}")
                self.transport.sendto("GO AHEAD".encode(), addr)
            else:
                print(f"Server with name '{name_connected}' not found.")
                self.transport.sendto(f"Server '{name_connected}' not found.".encode(), addr)
            kind = json_message.get("type")
            if kind == "answer":
                self.send_to_client(data)
            elif kind == "offer":
                self.send_to_server(data)
            elif kind == "bye":
                self.handle_bye(data)

        except ValueError as e:
            print(f"Error processing message: {e}")

    def send_to_client(self, data):
        client = next((m for m in self.members if "clientAddress" in m), None)
        if client:
            print(f"Forwarding 'answer' to client at {client['clientAddress']}")
            self.transport.sendto(data, client["clientAddress"])

    def send_to_server(self, data):
        server = next((m for m in self.members if "serverAddress" in m), None)
        if server:
            print(f"Forwarding 'offer' to server at {server['serverAddress']}")
            self.transport.sendto(data, server["serverAddress"])

    def handle_bye(self, data):
        print("Received 'BYE', resetting client connection.")
        # Reinicia solo la conexión del cliente
        self.members = [m for m in self.members if "clientAddress" not in m]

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
