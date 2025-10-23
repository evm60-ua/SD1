import os
import signal
import threading
import time
import logging
from engine import ChargingPointEngine

logger = logging.getLogger('CP_Multi')
logging.basicConfig(level=logging.INFO)

def make_cp_id(base, idx):
    return f"{base}_{idx+1}"

def start_engines():
    # Config desde env
    num = int(os.getenv('NUM_CP', '1'))
    base_id = os.getenv('CP_ID') or os.getenv('HOSTNAME') or 'CP'
    location = os.getenv('CP_LOCATION', 'Unknown Location')
    price = float(os.getenv('CP_PRICE', '0.30'))
    central_ip = os.getenv('CENTRAL_IP', 'central')
    central_port = int(os.getenv('CENTRAL_PORT', '5000'))
    kafka_broker = os.getenv('KAFKA_BROKER', 'kafka:9092')
    engine_port_base = int(os.getenv('ENGINE_PORT', '5001'))

    engines = []
    threads = []

    for i in range(num):
        cp_id = make_cp_id(base_id, i)
        engine_port = engine_port_base + i
        eng = ChargingPointEngine(
            cp_id=cp_id,
            location=location,
            price_kwh=price,
            central_ip=central_ip,
            central_port=central_port,
            kafka_broker=kafka_broker,
            engine_port=engine_port
        )
        t = threading.Thread(target=eng.start, name=f"engine-{cp_id}", daemon=True)
        engines.append(eng)
        threads.append(t)
        t.start()
        logger.info(f"Instancia CP iniciada: {cp_id} (engine_port={engine_port})")
        # pequeño delay para evitar picos simultáneos al registrar
        time.sleep(0.2)

    def shutdown(signum=None, frame=None):
        logger.info("Deteniendo todas las instancias CP...")
        for eng in engines:
            try:
                eng.stop()
            except Exception:
                logger.exception("Error deteniendo engine")
        # dar tiempo a cerrar
        time.sleep(1)
        logger.info("Todas las instancias detenidas.")
        # si estamos en proceso principal, salir
        try:
            os._exit(0)
        except SystemExit:
            pass

    # manejar SIGINT/SIGTERM
    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    # mantener vivo mientras las threads corran
    try:
        while True:
            alive = any(t.is_alive() for t in threads)
            if not alive:
                break
            time.sleep(1)
    except KeyboardInterrupt:
        shutdown()

if __name__ == "__main__":
    start_engines()