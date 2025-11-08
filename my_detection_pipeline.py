# region imports
import threading
import setproctitle
import time

from hailo_apps.hailo_app_python.core.common.installation_utils import detect_hailo_arch
from hailo_apps.hailo_app_python.core.common.core import get_default_parser, get_resource_path
from hailo_apps.hailo_app_python.core.common.defines import (
    DETECTION_APP_TITLE,
    DETECTION_PIPELINE,
    RESOURCES_MODELS_DIR_NAME,
    RESOURCES_SO_DIR_NAME,
    DETECTION_POSTPROCESS_SO_FILENAME,
    DETECTION_POSTPROCESS_FUNCTION
)
from hailo_apps.hailo_app_python.core.gstreamer.gstreamer_helper_pipelines import (
    INFERENCE_PIPELINE,
    INFERENCE_PIPELINE_WRAPPER,
    TRACKER_PIPELINE,
    USER_CALLBACK_PIPELINE,
    DISPLAY_PIPELINE
)
from hailo_apps.hailo_app_python.core.gstreamer.gstreamer_app import GStreamerApp, app_callback_class, dummy_callback
from config import MODEL_HEF_PATH, BATCH_SIZE, NMS_SCORE_THRESHOLD, NMS_IOU_THRESHOLD

import gi
gi.require_version('Gst', '1.0')
from gi.repository import Gst
# endregion imports

class GStreamerDetectionApp(GStreamerApp):
    """Hailo detection app with appsrc feeding support (JPEG safe)."""

    def __init__(self, app_callback, user_data, parser=None):
        if parser is None:
            parser = get_default_parser()
        parser.add_argument("--labels-json", default=None, help="Path to custom labels JSON file")
        super().__init__(parser, user_data)

        # Hailo parameters
        self.batch_size = BATCH_SIZE
        self.nms_score_threshold = NMS_SCORE_THRESHOLD
        self.nms_iou_threshold = NMS_IOU_THRESHOLD

        # Architecture & model
        self.arch = detect_hailo_arch()
        self.hef_path = MODEL_HEF_PATH
        print(f"使用模型路径：{self.hef_path}")

        # Post-processing
        self.post_process_so = get_resource_path(
            DETECTION_PIPELINE, RESOURCES_SO_DIR_NAME, DETECTION_POSTPROCESS_SO_FILENAME
        )
        self.post_function_name = DETECTION_POSTPROCESS_FUNCTION

        # Labels JSON
        self.labels_json = self.options_menu.labels_json

        self.app_callback = app_callback
        self.thresholds_str = (
            f"nms-score-threshold={self.nms_score_threshold} "
            f"nms-iou-threshold={self.nms_iou_threshold} "
            f"output-format-type=HAILO_FORMAT_TYPE_FLOAT32"
        )

        setproctitle.setproctitle(DETECTION_APP_TITLE)

        # Create pipeline
        self.create_pipeline()

        # Get reference to appsrc element
        self.appsrc = self.pipeline.get_by_name("mysrc")
        if not self.appsrc:
            raise RuntimeError("Failed to get appsrc element")
        print("✅ appsrc element ready")

    def feed_frame_single(self, jpeg_bytes: bytes):
        """Feed a single frame safely; wait until it is consumed."""
        if not jpeg_bytes or not self.appsrc:
            return

        buf = Gst.Buffer.new_allocate(None, len(jpeg_bytes), None)
        buf.fill(0, jpeg_bytes)
        timestamp = time.time_ns()
        buf.pts = buf.dts = timestamp
        buf.duration = int(1e9 / self.frame_rate)

        while True:
            ret = self.appsrc.emit("push-buffer", buf)
            if ret == Gst.FlowReturn.OK:
                print("⚠️ appsrc success!")
                break  # 推送成功
            elif ret == Gst.FlowReturn.FLUSHING:
                print("⚠️ appsrc flushing, waiting...")
                time.sleep(0.001)
            else:
                print(f"⚠️ push-buffer returned {ret}, retrying...")
                time.sleep(0.001)

    # -----------------------------
    # Feed JPEG frame safely
    # -----------------------------
    def feed_frame(self, jpeg_bytes: bytes):
        """Push JPEG bytes into appsrc. Pipeline must contain jpegparse ! jpegdec."""
        if not jpeg_bytes or not self.appsrc:
            return

        # Each buffer must be new and writable
        buf = Gst.Buffer.new_allocate(None, len(jpeg_bytes), None)
        buf.fill(0, jpeg_bytes)
        timestamp = time.time_ns()
        buf.pts = buf.dts = timestamp
        buf.duration = int(1e9 / self.frame_rate)

        ret = self.appsrc.emit("push-buffer", buf)
        if ret == Gst.FlowReturn.FLUSHING:
            print("⚠️ appsrc is flushing, skipping frame")
        elif ret != Gst.FlowReturn.OK:
            print(f"⚠️ appsrc push-buffer returned {ret}")

    # -----------------------------
    # Pipeline string with JPEG decoding
    # -----------------------------
    def get_pipeline_string(self):
        """Return pipeline string suitable for feeding JPEG bytes safely."""
        # source + JPEG decode
        source_pipeline = (
            f"appsrc name=mysrc is-live=true block=true format=time ! "
            f"queue name=mysrc_queue ! "
            f"jpegparse ! jpegdec ! "
            f"videoconvert ! videoscale ! "
            f"queue name=mysrc_scale_q ! "
            f"video/x-raw,format=RGB,width={self.video_width},height={self.video_height}"
        )

        detection_pipeline = INFERENCE_PIPELINE(
            hef_path=self.hef_path,
            post_process_so=self.post_process_so,
            post_function_name=self.post_function_name,
            batch_size=self.batch_size,
            config_json=self.labels_json,
            additional_params=self.thresholds_str
        )

        detection_pipeline_wrapper = INFERENCE_PIPELINE_WRAPPER(detection_pipeline)
        tracker_pipeline = TRACKER_PIPELINE(class_id=1)
        user_callback_pipeline = USER_CALLBACK_PIPELINE()
        display_pipeline = DISPLAY_PIPELINE(video_sink="autovideosink sync=false", sync=False, show_fps=self.show_fps)

        pipeline_string = (
            f'{source_pipeline} ! '
            f'{detection_pipeline_wrapper} ! '
            f'{tracker_pipeline} ! '
            f'{user_callback_pipeline} ! '
            f'{display_pipeline}'
        )
        print("Pipeline string:", pipeline_string)
        return pipeline_string

    # -----------------------------
    # Run in background thread
    # -----------------------------
    def start_in_thread(self):
        if hasattr(self, "_run_thread") and self._run_thread.is_alive():
            print("⚠️ GStreamerApp already running in thread.")
            return

        def _run():
            try:
                self.run()
            except Exception:
                import traceback
                print("❌ Exception in GStreamerApp thread:")
                traceback.print_exc()

        self._run_thread = threading.Thread(target=_run, daemon=True)
        self._run_thread.start()
        print("✅ GStreamerDetectionApp running in background thread.")
