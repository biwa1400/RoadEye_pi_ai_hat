#!/usr/bin/env python3
import gi
import sys
import time

gi.require_version('Gst', '1.0')
from gi.repository import Gst, GObject, GLib


class SimpleGstPipeline:
    """A simple GStreamer wrapper class that allows feeding JPEG frames externally."""

    def __init__(self):
        Gst.init(None)

        # Use appsrc instead of tcpserversrc
        # because data will come from a Python socket, not from GStreamer's built-in source
        self.pipeline_str = (
            "appsrc name=mysrc is-live=true block=true format=time ! "
            "jpegparse ! jpegdec ! videoconvert ! autovideosink sync=false"
        )

        print("Pipeline:", self.pipeline_str)
        self.pipeline = Gst.parse_launch(self.pipeline_str)

        # Retrieve appsrc element
        self.appsrc = self.pipeline.get_by_name("mysrc")
        if not self.appsrc:
            print("❌ Failed to get appsrc element.")
            sys.exit(1)

        # Start the pipeline
        self.pipeline.set_state(Gst.State.PLAYING)
        print("✅ GStreamer pipeline started.")

    def feed_data(self, jpeg_bytes: bytes):
        """Feed a JPEG-encoded frame into the pipeline."""
        if not jpeg_bytes:
            return

        # Allocate a new buffer and copy frame data
        buf = Gst.Buffer.new_allocate(None, len(jpeg_bytes), None)
        buf.fill(0, jpeg_bytes)

        # Set timestamps for synchronization
        timestamp = time.time_ns()
        buf.pts = buf.dts = timestamp
        buf.duration = int(1e9 / 30)  # Assume 30 FPS

        # Push the buffer into appsrc
        try:
            ret = self.appsrc.emit("push-buffer", buf)
            if ret != Gst.FlowReturn.OK:
                print(f"⚠️ GStreamer push-buffer returned {ret}")
        except Exception as e:
            print(f"❌ Exception pushing buffer: {e}")

    def stop(self):
        """Safely stop and release the GStreamer pipeline."""
        print("🛑 Stopping GStreamer pipeline...")
        self.pipeline.set_state(Gst.State.NULL)
