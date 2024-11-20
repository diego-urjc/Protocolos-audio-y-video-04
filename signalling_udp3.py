import asyncio
import json

async def reception(data, addr, transport):
    message = data.decode()
    print('Received %r from %s' % (message, addr))

    if message == 'REGISTER CLIENT':
        SignallingProtocol.members["clientAddress"] = addr
        print(f"Client registered at {addr}")
        transport.sendto("ACK".encode(), SignallingProtocol.members["clientAddress"])

    elif message == 'REGISTER SERVER':
        SignallingProtocol.members["serverAddress"] = addr
        print(f"Server registered at {addr}")
        transport.sendto("ACK".encode(), SignallingProtocol.members["serverAddress"])
        if SignallingProtocol.members["clientAddress"] is None:
            while SignallingProtocol.members["clientAddress"] is None:
                await asyncio.sleep(0.1)
        transport.sendto("GO AHEAD".encode(), SignallingProtocol.members["clientAddress"])

    else:
        try:
            jsonMessage = json.loads(message)
            print("JSON received")
        except ValueError:
            print("Invalid JSON")
            return
        kind = jsonMessage['type']
        if kind == 'answer':
            print('Send %r to %s' % (kind, SignallingProtocol.members["clientAddress"]))
            try:
                transport.sendto(data, SignallingProtocol.members["clientAddress"])
            except:
                pass
        elif kind == 'offer':
            print('Send %r to %s' % (kind, SignallingProtocol.members["serverAddress"]))
            try:
                transport.sendto(data, SignallingProtocol.members["serverAddress"])
            except:
                pass
        elif kind == 'bye':
            print('Received BYE, shutting down server.')
            transport.sendto(data, SignallingProtocol.members["serverAddress"])
            asyncio.get_event_loop().stop()  # Detener el servidor

class SignallingProtocol:
    members = {"clientAddress": None, "serverAddress": None}

    def __init__(self):
        self.transport = None
        self.members = {"clientAddress": None, "serverAddress": None}

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        asyncio.ensure_future(reception(data, addr, self.transport))

    def connection_lost(self, exc):

        if exc:
            print(f"Connection lost due to: {exc}")
        else:
            print("Connection closed successfully.")
        # Aquí puedes realizar acciones de limpieza si es necesario
        asyncio.get_event_loop().stop()  # Detener el loop si lo deseas


async def main():
    print("Starting UDP server")

    loop = asyncio.get_running_loop()

    # Crear el servidor de señalización
    transport, protocol = await loop.create_datagram_endpoint(
        lambda: SignallingProtocol(),
        local_addr=('127.0.0.1', 9999))

    try:
        await asyncio.sleep(3600)  # Servir durante 1 hora.
    except asyncio.CancelledError:  # Maneja la cancelación del loop (por ejemplo, al cerrar manualmente)
        print("Server stopped manually.")
    finally:
        transport.close()
        print("Server has been shut down.")

asyncio.run(main())
