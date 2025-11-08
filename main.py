import time
from simple_tcp_server import SingleThreadRobustTCPHost
from simple_gst_pipeline import SimpleGstPipeline  # 用于 test1
from hailo_apps.hailo_app_python.core.gstreamer.gstreamer_app import app_callback_class
from hailo_apps.hailo_app_python.core.gstreamer.gstreamer_app import dummy_callback
from my_detection_pipeline import GStreamerDetectionApp
# 引入你现有的 GStreamerDetectionApp
# from your_module import GStreamerDetectionApp, app_callback_class, dummy_callback
import gi
gi.require_version('Gst', '1.0')
from gi.repository import Gst

# -----------------------------
# test1(): simple pipeline test
# -----------------------------
def test1():
    """Test SimpleGstPipeline with TCP feed."""
    gst_player = SimpleGstPipeline()

    def socket_receive_data(data: bytes):
        print(f"[Callback] Received {len(data)} bytes")
        gst_player.feed_data(data)
        server.send_response(b"ACK_FROM_SERVER")

    server = SingleThreadRobustTCPHost(
        host="0.0.0.0",
        port=5000,
        on_receive=socket_receive_data,
        buffer_size=1024 * 1024
    )
    server.start()

    try:
        while True:
            time.sleep(10)
    except KeyboardInterrupt:
        print("Stopping server and pipeline...")
        gst_player.stop()
        server.stop()


# -----------------------------
# test2(): GStreamerDetectionApp + appsrc test
# -----------------------------
def test2():

    def app_callback(pad, info, user_data):
        print("app_callback!!!app_callback")
        buffer = info.get_buffer()
        # Check if the buffer is valid
        if buffer is None:
            return Gst.PadProbeReturn.OK

        # Using the user_data to count the number of frames
        user_data.increment()
        string_to_print = f"Frame count: {user_data.get_count()}\n"
        print(string_to_print)
        server.send_response(b"ACK_FROM_SERVER")
        return Gst.PadProbeReturn.OK

    """Test GStreamerDetectionApp with TCP feed to appsrc pipeline."""
    user_data = app_callback_class()
    app = GStreamerDetectionApp(app_callback, user_data)




    def socket_receive_data(data: bytes):
        print(f"[Callback] Received {len(data)} bytes")
        for _ in range(1):
            app.feed_frame(data)
        #server.send_response(b"ACK_FROM_SERVER")

    server = SingleThreadRobustTCPHost(
        host="0.0.0.0",
        port=5000,
        on_receive=socket_receive_data,
        buffer_size=1024 * 1024
    )
    server.start()
    app.run()





    try:
        while True:
            time.sleep(10)
    except KeyboardInterrupt:
        print("Stopping server and appsrc pipeline...")
        app.appsrc_pipeline.set_state(Gst.State.NULL)
        server.stop()


# -----------------------------
# Main entry: choose test
# -----------------------------
if __name__ == "__main__":
    print("Choose which test to run: 1 or 2")
    choice = input("Enter 1 for SimpleGstPipeline, 2 for GStreamerDetectionApp: ").strip()
    if choice == "1":
        test1()
    elif choice == "2":
        test2()
    else:
        print("Invalid choice, exiting.")
