import subprocess
import time
import sys
import os
from loguru import logger

# Setup Logs Folder
os.makedirs("logs", exist_ok=True)
logger.remove()
logger.add(sys.stderr, format="<green>{time:HH:mm:ss}</green> | <level>{level: <8}</level> | {message}", level="INFO")
logger.add("logs/master_control.log", rotation="10 MB", retention="7 days", level="DEBUG")

def start_service(name, path):
    log_file = open(f"logs/{name.lower()}.log", "a")
    logger.info(f"🚀 Starting {name}")
    return subprocess.Popen([sys.executable, path], stdout=log_file, stderr=log_file)

def stop_service(name, process):
    if process:
        logger.warning(f"🛑 Stopping {name}")
        process.terminate()
        process.wait()

def run_task(name, path):
    logger.info(f"🔄 Running {name}")
    result = subprocess.run([sys.executable, path], capture_output=True, text=True)

    if result.returncode == 0:
        logger.success(f"✅ {name} completed")
    else:
        logger.error(f"❌ {name} failed:\n{result.stderr}")

def master_controller():
    last_train_time = 0

    try:
        while True:
            cycle_start = time.time()

            # 1. Start Producer + Consumer
            producer = start_service("PRODUCER", "services/generator/src/producer.py")
            consumer = start_service("CONSUMER", "services/processor/consumer.py")

            logger.info("⏳ Running streaming for 10 minutes...")
            time.sleep(600)  # 10 minutes

            # 2. Stop Producer + Consumer
            stop_service("PRODUCER", producer)
            stop_service("CONSUMER", consumer)

            # 3. Run Enrichment
            run_task("ENRICHMENT", "services/processor/enrichment.py")

            # 4. Run Training every 15 minutes (independent)
            current_time = time.time()
            if current_time - last_train_time >= 900:  # 15 min
                run_task("ML_TRAINING", "services/ml_engine/train.py")
                last_train_time = current_time

            logger.info("🔁 Cycle complete. Restarting...")

    except KeyboardInterrupt:
        logger.warning("Shutting down controller...")

if __name__ == "__main__":
    master_controller()