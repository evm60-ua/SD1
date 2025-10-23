#!/usr/bin/env python3
"""
EV_CP - Charging Point (Engine + Monitor)
Sistema Distribuido - Práctica EVCharging 25/26
"""

import os
import sys
import threading
import logging
from flask import Flask, render_template
from flask_socketio import SocketIO
from flask_cors import CORS

from engine import ChargingPointEngine
from monitor import ChargingPointMonitor

# Configuración de logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/cp.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger('EV_CP')

class ChargingPointApp:
    def __init__(self):
        """Inicializa el Charging Point completo"""
        # Variables de entorno
        # Preferir CP_ID pasado por env; si no, usar HOSTNAME (útil al escalar) o un fallback fijo
        self.cp_id = os.getenv('CP_ID') or os.getenv('HOSTNAME') or 'CP001'
        self.location = os.getenv('CP_LOCATION', 'Unknown Location')
        self.price_kwh = float(os.getenv('CP_PRICE', 0.30))
        self.kafka_broker = os.getenv('KAFKA_BROKER', 'kafka:9092')
        self.central_ip = os.getenv('CENTRAL_IP', 'central')
        self.central_port = int(os.getenv('CENTRAL_PORT', 5000))
        self.engine_port = int(os.getenv('ENGINE_PORT', 5001))
        self.web_port = int(os.getenv('WEB_PORT', 8081))
        
        logger.info(f"Inicializando Charging Point {self.cp_id}")
        logger.info(f"Ubicación: {self.location}")
        logger.info(f"Precio: {self.price_kwh} €/kWh")
        
        # Crear componentes
        self.engine = ChargingPointEngine(
            self.cp_id,
            self.location,
            self.price_kwh,
            self.central_ip,
            self.central_port,
            self.kafka_broker,
            self.engine_port
        )
        
        self.monitor = ChargingPointMonitor(
            self.cp_id,
            self.engine,
            self.central_ip,
            self.central_port
        )
        
        # Flask para interfaz web
        self.app = Flask(__name__,
                        template_folder='web',
                        static_folder='web')
        CORS(self.app)
        self.socketio = SocketIO(self.app, cors_allowed_origins="*")
        
        self.setup_routes()
        self.setup_socketio()
        
        logger.info(f"Charging Point {self.cp_id} inicializado")

    def setup_routes(self):
        """Configura las rutas HTTP"""
        
        @self.app.route('/')
        def index():
            """Página principal del monitor local"""
            return render_template('index.html',
                                 cp_id=self.cp_id,
                                 location=self.location,
                                 price=self.price_kwh)
        
        @self.app.route('/api/status')
        def get_status():
            """Devuelve el estado actual del CP"""
            return {
                'cp_id': self.cp_id,
                'location': self.location,
                'price_kwh': self.price_kwh,
                'state': self.engine.state,
                'current_consumption': self.engine.current_consumption,
                'current_cost': self.engine.current_cost,
                'current_driver': self.engine.current_driver,
                'health_status': self.monitor.health_status,
                'last_heartbeat': self.monitor.last_heartbeat
            }

    def setup_socketio(self):
        """Configura WebSocket para actualizaciones en tiempo real"""
        
        @self.socketio.on('connect')
        def handle_connect():
            logger.info("Cliente web conectado al monitor local")
        
        @self.socketio.on('disconnect')
        def handle_disconnect():
            logger.info("Cliente web desconectado del monitor local")
        
        @self.socketio.on('simulate_failure')
        def handle_simulate_failure():
            """Simula una avería"""
            logger.warning("Simulación de avería solicitada desde interfaz web")
            self.engine.simulate_failure()
        
        @self.socketio.on('resolve_failure')
        def handle_resolve_failure():
            """Resuelve una avería"""
            logger.info("Resolución de avería solicitada desde interfaz web")
            self.engine.resolve_failure()
        
        @self.socketio.on('manual_supply')
        def handle_manual_supply(data):
            """Inicia un suministro manual"""
            logger.info("Suministro manual solicitado desde interfaz web")
            self.engine.start_manual_supply()
        
        @self.socketio.on('plug_vehicle')
        def handle_plug():
            """Simula enchufar vehículo"""
            logger.info("Vehículo enchufado desde interfaz web")
            self.engine.plug_vehicle()
        
        @self.socketio.on('unplug_vehicle')
        def handle_unplug():
            """Simula desenchufar vehículo"""
            logger.info("Vehículo desenchufado desde interfaz web")
            self.engine.unplug_vehicle()

    def broadcast_update(self, data):
        """Envía actualización a clientes web conectados"""
        self.socketio.emit('cp_update', data)

    def run(self):
        """Inicia todos los componentes"""
        try:
            # Registrar métodos de actualización
            self.engine.set_update_callback(self.broadcast_update)
            self.monitor.set_update_callback(self.broadcast_update)
            
            # Iniciar engine en thread
            engine_thread = threading.Thread(target=self.engine.start, daemon=True)
            engine_thread.start()
            
            # Iniciar monitor en thread
            monitor_thread = threading.Thread(target=self.monitor.start, daemon=True)
            monitor_thread.start()
            
            # Iniciar servidor web (bloqueante)
            logger.info(f"Iniciando interfaz web en puerto {self.web_port}...")
            self.socketio.run(self.app,
                            host='0.0.0.0',
                            port=self.web_port,
                            debug=False,
                            use_reloader=False)
        
        except KeyboardInterrupt:
            logger.info(f"Deteniendo Charging Point {self.cp_id}...")
        except Exception as e:
            logger.error(f"Error en Charging Point: {e}", exc_info=True)
        finally:
            self.shutdown()

    def shutdown(self):
        """Cierra todos los componentes"""
        logger.info("Cerrando componentes...")
        self.engine.stop()
        self.monitor.stop()
        logger.info(f"Charging Point {self.cp_id} detenido")


if __name__ == "__main__":
    cp_app = ChargingPointApp()
    cp_app.run()
