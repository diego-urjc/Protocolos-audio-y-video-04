import asyncio
import json
from aiortc import RTCPeerConnection, RTCSessionDescription

class UDPSignaling:
    transport = None  # Transporte UDP compartido
    address = ("127.0.0.1", 9999)  # Dirección del servidor de señalización
    name_s = input("Enter server name: ")

    def __init__(self, on_con_lost):
        self.pc = None  # Conexión RTC por cliente
        self.on_con_lost = on_con_lost

    def connection_made(self, transport):
        UDPSignaling.transport = transport
        self.register_server()

    def register_server(self):
        message = "REGISTER SERVER"
        UDPSignaling.transport.sendto(message.encode(), UDPSignaling.address)
        UDPSignaling.transport.sendto(self.name_s.encode(), UDPSignaling.address)

    def datagram_received(self, data, addr):
        print(f"Received message from {addr}: {data.decode()}")
        asyncio.ensure_future(self.handle_offer(data, addr))

    async def handle_offer(self, data, addr):
        try:
            obj = json.loads(data.decode())
            if obj["type"] == "offer":
                # Crear un nuevo RTCPeerConnection para este cliente
                self.pc = RTCPeerConnection()
                name_target = obj.get("name")
                if name_target == self.name_s:   # Verifica si es el servidor correcto
                    print(f"Offer matched to server: {self.name_s}")

                else:
                    print(f"Offer does not match server: {self.name_s}")

                # Configurar eventos en el canal de datos
                @self.pc.on("datachannel")
                def on_datachannel(channel):
                    print(f"Data channel opened by {addr}.")

                    @channel.on("message")
                    def on_message(message):
                        print(f"Received message: {message}")
                        channel.send(f"Echo: {message}")

                # Configurar la oferta recibida
                await self.pc.setRemoteDescription(RTCSessionDescription(**obj))
                print("Offer received and set as remote description.")

                # Crear una respuesta (answer)
                answer = await self.pc.createAnswer()
                await self.pc.setLocalDescription(answer)

                # Enviar la respuesta al cliente
                message = json.dumps({
                    "type": "answer",
                    "sdp": self.pc.localDescription.sdp
                }).encode()
                UDPSignaling.transport.sendto(message, addr)
                print(f"Answer sent to client {addr}.")

            elif obj["type"] == "bye":
                print(f"Received BYE message from {addr}. Closing connection.")
                if self.pc:
                    await self.pc.close()
                    self.pc = None
        except Exception as e:
            print("Waiting..")


    def error_received(self, exc):
        print(f"Error received: {exc}")

    def connection_lost(self, exc):
        print("Connection closed.")
        self.on_con_lost.set_result(True)


async def connect_server():
    loop = asyncio.get_running_loop()
    on_con_lost = loop.create_future()

    transport, protocol = await loop.create_datagram_endpoint(
        lambda: UDPSignaling(on_con_lost),
        local_addr=("127.0.0.1", 8887)
    )
    print("Server is running. Awaiting offers...")

    try:
        await on_con_lost
    finally:
        transport.close()

if __name__ == "__main__":
    asyncio.run(connect_server())
