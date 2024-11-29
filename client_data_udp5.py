import asyncio
import json
import time
from aiortc import RTCPeerConnection, RTCSessionDescription


class UDPSignaling:
    transport = None
    server_address = ("127.0.0.1", 9999)  # Dirección del servidor de señalización

    def __init__(self, pc, on_con_lost):
        self.pc = pc
        self.on_con_lost = on_con_lost

    def connection_made(self, transport):
        UDPSignaling.transport = transport
        self.register_client()

    def register_client(self):
        message = "REGISTER CLIENT"
        UDPSignaling.transport.sendto(message.encode(), UDPSignaling.server_address)
        print("Sent: REGISTER CLIENT")

    def datagram_received(self, data, addr):
        message = data.decode()
        print(f"Received from {addr}: {message}")
        asyncio.ensure_future(self.handle_response(message))

    async def handle_response(self, message):
        try:
            obj = json.loads(message)
            if obj["type"] == "answer":
                await self.pc.setRemoteDescription(RTCSessionDescription(**obj))
                print("Answer received and set as remote description.")
            elif obj["type"] == "bye":
                print("Received BYE from server. Closing connection.")
                self.on_con_lost.set_result(True)
        except json.JSONDecodeError:
            if message == "ACK":
                print("Acknowledgment received: Registered with server.")
            elif message == "GO AHEAD":
                print("Server is ready. Proceeding with offer.")

    def connection_lost(self, exc):
        print("Connection closed.")
        self.on_con_lost.set_result(True)


async def connect_to_server(pc):
    loop = asyncio.get_running_loop()
    on_con_lost = loop.create_future()

    transport, protocol = await loop.create_datagram_endpoint(
        lambda: UDPSignaling(pc, on_con_lost),
        remote_addr=UDPSignaling.server_address
    )
    print("Connected to signaling server.")

    try:
        await on_con_lost
    finally:
        transport.close()

async def send_messages(channel):
    for count in range(12):
        message = f"ping {current_stamp()}"
        print(f"Sending: {message}")
        channel.send(message)
        await asyncio.sleep(1)

    bye_message = json.dumps({"type": "bye"})
    print(f"Sending BYE: {bye_message}")
    channel.send(bye_message)


async def run_offer(pc):
    # Create a data channel
    channel = pc.createDataChannel("chat")
    print(f"Channel created: {channel.label}")



    @channel.on("open")
    def on_open():
        asyncio.ensure_future(send_messages())

    @channel.on("message")
    def on_message(message):
        print(f"Received: {message}")
        if isinstance(message, str) and message.startswith("pong"):
            elapsed_ms = (current_stamp() - int(message[5:])) / 1000
            print(f"RTT: {elapsed_ms:.2f} ms")

    async def send_messages():
        for count in range(12):
            message = f"ping {current_stamp()}"
            print(f"Sending: {message}")
            channel.send(message)
            await asyncio.sleep(1)

        bye_message = json.dumps({"type": "bye"})
        print(f"Sending BYE: {bye_message}")
        channel.send(bye_message)

    # Create and send the offer
    await pc.setLocalDescription(await pc.createOffer())
    offer_message = json.dumps({
        "type": "offer",
        "sdp": pc.localDescription.sdp,
        "name": input("Enter the name of the server you want to connect to: ")
    }).encode()
    UDPSignaling.transport.sendto(offer_message, UDPSignaling.server_address)


time_start = None
def current_stamp():
    global time_start
    if time_start is None:
        time_start = time.time()
        return 0
    else:
        return int((time.time() - time_start) * 1000000)

if __name__ == "__main__":
    pc = RTCPeerConnection()
    signaling_task = connect_to_server(pc)
    run_task = run_offer(pc)

    loop = asyncio.get_event_loop()
    try:
        loop.run_until_complete(asyncio.gather(signaling_task, run_task))
    except KeyboardInterrupt:
        pass
    finally:
        loop.run_until_complete(pc.close())
        print("Connection closed.")