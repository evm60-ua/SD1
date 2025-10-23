#!/usr/bin/env python3
import os
import signal
import time
import logging
import sys

from driver_kafka import DriverKafkaHandler

# logging básico
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/driver.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger('DriverApp')

class DriverApp:
    def __init__(self):
        # IDs: preferir DRIVER_ID o usar HOSTNAME
        self.driver_id = os.getenv('DRIVER_ID') or os.getenv('HOSTNAME') or 'DRIVER001'
        self.broker = os.getenv('KAFKA_BROKER', 'kafka:9092')
        self.kafka = DriverKafkaHandler(self.broker, self.driver_id, self)
        self.available_cps = []
        self.running = False

    # llamado por driver_kafka cuando llegue una notificación de estado
    def handle_notification(self, msg_type, message):
        logger.info("Notificación recibida: %s -> %s", msg_type, message)

    # actualizado por eventos del sistema (lista de CPs)
    def update_available_cps(self, cps):
        self.available_cps = cps or []
        logger.info("Lista de CPs actualizada (%d)", len(self.available_cps))

    def request_supply(self, cp_id):
        logger.info("Solicitando suministro en %s", cp_id)
        ok = self.kafka.request_supply(cp_id)
        if ok:
            logger.info("Solicitud enviada correctamente")
        else:
            logger.error("Fallo al enviar la solicitud")

    def run(self):
        """Arranca consumidores y mantiene el proceso vivo"""
        logger.info("Iniciando DriverApp %s", self.driver_id)
        self.running = True
        self.kafka.start_consumers()

        # soporte para pedir automáticamente un CP desde la variable AUTO_REQUEST_CP
        auto_cp = os.getenv('AUTO_REQUEST_CP')
        if auto_cp:
            # pequeño delay para permitir que se inicien consumidores y central
            time.sleep(2)
            self.request_supply(auto_cp)

        def _shutdown(signum, frame):
            logger.info("Signal %s recibido: cerrando", signum)
            self.shutdown()
            # asegurar salida en contenedor
            try:
                sys.exit(0)
            except SystemExit:
                os._exit(0)

        signal.signal(signal.SIGINT, _shutdown)
        signal.signal(signal.SIGTERM, _shutdown)

        # loop principal: permanecer vivo
        try:
            while self.running:
                time.sleep(1)
        except KeyboardInterrupt:
            _shutdown(None, None)

    def shutdown(self):
        logger.info("Deteniendo DriverApp...")
        self.running = False
        try:
            self.kafka.stop()
        except Exception:
            logger.exception("Error deteniendo Kafka handler")
        logger.info("DriverApp detenido")


if __name__ == "__main__":
    app = DriverApp()
    app.run()