#!/usr/bin/env python3
import socket
import threading
import time
import traceback


class SingleThreadRobustTCPHost:
    """
    Robust single-thread TCP host that ensures complete JPEG frames.
    - One background thread handles listening, accepting, and receiving.
    - Only one client is allowed.
    - The receive loop triggers a user callback with complete JPEG frames.
    - External threads can call send_response() to send data.
    - Automatically recovers from connection errors.
    """

    def __init__(self, host='0.0.0.0', port=5000, on_receive=None,
                 retry_interval=2, buffer_size=8192):
        """
        :param host: IP to bind
        :param port: Port to listen
        :param on_receive: Callback, signature on_receive(data: bytes) -> None
        :param retry_interval: Delay before retrying after socket error
        :param buffer_size: Max receive buffer
        """
        self.host = host
        self.port = port
        self.on_receive = on_receive
        self.retry_interval = retry_interval
        self.buffer_size = buffer_size

        self.server_socket = None
        self.client_socket = None
        self.running = False
        self.lock = threading.Lock()

    # ===========================================================
    # Public methods
    # ===========================================================
    def start(self):
        """Start one background thread to listen and receive."""
        self.running = True
        thread = threading.Thread(target=self._main_loop, daemon=True)
        thread.start()
        print(f"[Server] ✅ Started on {self.host}:{self.port}")

    def stop(self):
        """Stop the server and close sockets."""
        self.running = False
        with self.lock:
            if self.client_socket:
                try:
                    self.client_socket.close()
                except:
                    pass
                self.client_socket = None
            if self.server_socket:
                try:
                    self.server_socket.close()
                except:
                    pass
                self.server_socket = None
        print("[Server] ⏹️ Stopped")

    def send_response(self, data: bytes):
        """Send data back to the connected client. Safe to call from any thread."""
        with self.lock:
            if not self.client_socket:
                print("[Server] ⚠️ No client connected, send ignored.")
                return
            try:
                self.client_socket.sendall(data)
                print(f"[Server] 📤 Sent {len(data)} bytes.")
            except Exception as e:
                print(f"[Server] ⚠️ Send failed: {e}")
                self._cleanup_client()

    # ===========================================================
    # Internal methods
    # ===========================================================
    def _main_loop(self):
        """Listen, accept, and receive in one thread."""
        while self.running:
            try:
                # Recreate server socket if needed
                if not self.server_socket:
                    self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                    self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    self.server_socket.bind((self.host, self.port))
                    self.server_socket.listen(1)
                    print(f"[Server] 🔊 Listening on {self.host}:{self.port}")

                print("[Server] Waiting for client...")
                client, addr = self.server_socket.accept()
                print(f"[Server] 🤝 Client connected: {addr}")

                with self.lock:
                    self.client_socket = client

                # Start receive loop
                self._receive_loop()

            except Exception as e:
                print(f"[Server] ❌ Main loop error: {e}")
                traceback.print_exc()
                time.sleep(self.retry_interval)

    def _receive_loop(self):
        """Handle receive from one client until disconnect or error."""
        buffer = bytearray()  # 缓存数据，保证完整 JPEG 帧

        while self.running:
            with self.lock:
                sock = self.client_socket
            if not sock:
                break

            try:
                data = sock.recv(self.buffer_size)
                if not data:
                    print("[Server] 🔌 Client disconnected.")
                    break

                buffer.extend(data)

                # 解析完整 JPEG 帧
                while True:
                    start_idx = buffer.find(b'\xff\xd8')  # JPEG SOI
                    end_idx = buffer.find(b'\xff\xd9', start_idx + 2)  # JPEG EOI
                    if start_idx != -1 and end_idx != -1:
                        end_idx += 2  # 包括 EOI 本身
                        jpeg_frame = bytes(buffer[start_idx:end_idx])
                        if self.on_receive:
                            self.on_receive(jpeg_frame)
                        # 移除已处理的数据
                        buffer = buffer[end_idx:]
                    else:
                        break  # 没有完整帧，等待下次接收

            except (ConnectionResetError, BrokenPipeError):
                print("[Server] ⚠️ Connection lost.")
                break
            except Exception as e:
                print(f"[Server] ⚠️ Receive error: {e}")
                traceback.print_exc()
                break

        self._cleanup_client()

    def _cleanup_client(self):
        """Close and reset the client socket."""
        with self.lock:
            if self.client_socket:
                try:
                    self.client_socket.close()
                except:
                    pass
                self.client_socket = None
        print("[Server] 🧹 Client cleaned up, waiting for next connection.")


# ===========================================================
# Example usage
# ===========================================================
def handle_data(data: bytes):
    """Callback when client sends data."""
    print(f"[Callback] Received {len(data)} bytes, first 20 bytes: {data[:20]}")
    # 可以在这里 feed 到 pipeline
    server.send_response(b"ACK_FROM_SERVER")


if __name__ == "__main__":
    server = SingleThreadRobustTCPHost(
        host="0.0.0.0",
        port=5000,
        on_receive=handle_data,
        buffer_size=1024 * 1024
    )
    server.start()

    # 主线程保持运行
    try:
        while True:
            time.sleep(10)
    except KeyboardInterrupt:
        print("Stopping server...")
        server.stop()
