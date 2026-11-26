"""Compile the demo program and run OpenPLC v3 without its web interface."""

import shutil
import signal
import socket
import subprocess
import time
from pathlib import Path

WEBSERVER = Path("/workdir/webserver")
PLANT = Path("/plant")


def main() -> None:
    (WEBSERVER / "st_files").mkdir(exist_ok=True)
    shutil.copyfile(PLANT / "plant_sim.st", WEBSERVER / "st_files/plant_sim.st")
    debug_template = WEBSERVER / "core/debug.blank"
    if debug_template.is_file():
        shutil.copyfile(debug_template, WEBSERVER / "core/debug.cpp")
    subprocess.run(["./scripts/compile_program.sh", "plant_sim.st"], cwd=WEBSERVER, check=True)
    with subprocess.Popen(["./core/openplc"], cwd=WEBSERVER) as runtime:
        signal.signal(signal.SIGTERM, lambda *_: runtime.terminate())
        try:
            for _ in range(100):
                if runtime.poll() is not None:
                    raise RuntimeError("OpenPLC exited before starting Modbus")
                try:
                    with socket.create_connection(("127.0.0.1", 43628), timeout=0.5) as conn:
                        conn.sendall(b"start_modbus(502)\n")
                        with conn.makefile("rb") as reply:
                            if reply.readline(64).strip() != b"OK":
                                raise RuntimeError("OpenPLC rejected the Modbus startup command")
                    break
                except OSError:
                    time.sleep(0.1)
            else:
                raise RuntimeError("OpenPLC control socket did not start")
            raise SystemExit(runtime.wait())
        finally:
            if runtime.poll() is None:
                runtime.terminate()


if __name__ == "__main__":
    main()
