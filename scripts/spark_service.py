
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import subprocess
import threading

PROJECT_DIR = "/opt/retailpulse"
SPARK_SCRIPT = f"{PROJECT_DIR}/src/transform/transform_sales_spark.py"

HOST = "0.0.0.0"
PORT = 7077

# Prevent simultaneous Spark jobs.
job_lock = threading.Lock()


class SparkHandler(BaseHTTPRequestHandler):

    def send_json(self, status_code, data):
        response = json.dumps(data).encode("utf-8")

        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)

    def do_POST(self):

        if self.path != "/run-spark":
            self.send_json(404, {"status": "error", "message": "Not found"})
            return

        if not job_lock.acquire(blocking=False):
            self.send_json(
                409,
                {"status": "error", "message": "A Spark job is already running"}
            )
            return

        try:
            print("Starting RetailPulse Spark transformation...", flush=True)

            result = subprocess.run(
                [
                    "/opt/spark/bin/spark-submit",
                    "--master",
                    "local[2]",
                    SPARK_SCRIPT
                ],
                cwd=PROJECT_DIR,
                capture_output=True,
                text=True,
                timeout=1800
            )

            if result.returncode != 0:
                print(result.stderr, flush=True)

                self.send_json(
                    500,
                    {
                        "status": "failed",
                        "return_code": result.returncode,
                        "stdout": result.stdout[-12000:],
                        "stderr": result.stderr[-12000:]
                    }
                )
                return

            print(result.stdout, flush=True)

            self.send_json(
                200,
                {
                    "status": "success",
                    "message": "Spark transformation completed",
                    "stdout": result.stdout[-12000:]
                }
            )

        except subprocess.TimeoutExpired:
            self.send_json(
                504,
                {"status": "failed", "message": "Spark job timed out"}
            )

        except Exception as error:
            self.send_json(
                500,
                {"status": "failed", "message": str(error)}
            )

        finally:
            job_lock.release()

    def log_message(self, format, *args):
        print(format % args, flush=True)


if __name__ == "__main__":
    server = HTTPServer((HOST, PORT), SparkHandler)

    print(
        f"RetailPulse Spark service listening on {HOST}:{PORT}",
        flush=True
    )

    server.serve_forever()