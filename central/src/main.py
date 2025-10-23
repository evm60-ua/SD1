#!/usr/bin/env python3
"""
EV_Central - Sistema Central de Control y Monitorización
Sistema Distribuido - Práctica EVCharging 25/26
"""

import os
import sys
import json
import threading
import logging
from datetime import datetime
from flask import Flask, render_template, jsonify, request
from flask_socketio import SocketIO, emit
from flask_cors import CORS

from socket_server import SocketServer
from kafka_handler import KafkaHandler
from database import Database

# Configuración de logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/central.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger('EV_Central')

class EVCentral:
    def __init__(self):
        """Inicializa el sistema central"""
        # Variables de entorno
        self.listen_port = int(os.getenv('LISTEN_PORT', 5000))
        self.web_port = int(os.getenv('WEB_PORT', 8080))
        self.kafka_broker = os.getenv('KAFKA_BROKER', 'kafka:9092')
        self.mongodb_uri = os.getenv('MONGODB_URI', 'mongodb://admin:admin123@mongodb:27017/evcharging?authSource=admin')
        
        # Estado del sistema
        self.charging_points = {}  # {cp_id: {state, location, price, ...}}
        self.active_supplies = {}  # {supply_id: {cp_id, driver_id, ...}}
        self.drivers_connected = {}  # {driver_id: websocket}
        # Lock para proteger estructuras compartidas cuando hay réplicas
        self.lock = threading.Lock()
        
        # Inicializar componentes
        logger.info("Iniciando EV_Central...")
        
        # Base de datos (tolerante a fallos)
        try:
            self.db = Database(self.mongodb_uri)
            logger.info("Conectado a la base de datos")
        except Exception:
            logger.exception("No se pudo conectar a la BD. Funcionando en modo degradado.")
            self.db = None
        
        # Servidor Socket para CPs (puede fallar; la app debe gestionar el modo degradado)
        try:
            self.socket_server = SocketServer(self.listen_port, self)
            logger.info("SocketServer inicializado")
        except Exception:
            logger.exception("No se pudo iniciar SocketServer. Algunas funciones estarán limitadas.")
            self.socket_server = None
        
        # Kafka para comunicación asíncrona
        try:
            self.kafka = KafkaHandler(self.kafka_broker, self)
            logger.info("KafkaHandler inicializado")
        except Exception:
            logger.exception("No se pudo conectar a Kafka. Comunicaciones asíncronas limitadas.")
            self.kafka = None
        
        # Flask para interfaz web
        self.app = Flask(__name__, 
                         template_folder='web',
                         static_folder='web')
        CORS(self.app)
        self.socketio = SocketIO(self.app, cors_allowed_origins="*")
        
        self.setup_routes()
        self.setup_socketio()
        
        # Cargar CPs desde BD (si disponible)
        self.load_charging_points()
        
        logger.info(f"EV_Central inicializado (socket_port={self.listen_port}, web_port={self.web_port})")

    def load_charging_points(self):
        """Carga los puntos de recarga desde la base de datos"""
        if not self.db:
            logger.warning("BD no disponible: no se cargarán CPs desde BD")
            return
        try:
            cps = self.db.get_all_charging_points()
            with self.lock:
                for cp in cps:
                    cp_id = str(cp.get('cp_id') or cp.get('_id'))
                    self.charging_points[cp_id] = {
                        'cp_id': cp_id,
                        'location': cp.get('location', 'TBD'),
                        'price_kwh': cp.get('price_kwh', 0.0),
                        'state': 'DISCONNECTED',
                        'current_consumption': 0,
                        'current_cost': 0,
                        'current_driver': None,
                        'last_update': None
                    }
            logger.info(f"Cargados {len(self.charging_points)} puntos de recarga")
        except Exception as e:
            logger.exception(f"Error cargando CPs desde BD: {e}")

    def setup_routes(self):
        """Configura las rutas HTTP"""
        
        @self.app.route('/')
        def index():
            """Página principal con panel de monitorización"""
            return render_template('index.html')
        
        @self.app.route('/health')
        def health():
            """Estado simple de salud del servicio y dependencias"""
            status = {
                'service': 'ok',
                'db': bool(self.db),
                'kafka': bool(self.kafka),
                'socket_server': bool(self.socket_server)
            }
            return jsonify(status)
        
        @self.app.route('/api/charging_points')
        def get_charging_points():
            """Devuelve el estado de todos los CPs"""
            with self.lock:
                cps = list(self.charging_points.values())
            return jsonify(cps)
        
        @self.app.route('/api/charging_points/<cp_id>')
        def get_charging_point(cp_id):
            """Devuelve el estado de un CP específico"""
            with self.lock:
                cp = self.charging_points.get(cp_id)
            if cp:
                return jsonify(cp)
            return jsonify({'error': 'CP no encontrado'}), 404
        
        @self.app.route('/api/charging_points/<cp_id>/stop', methods=['POST'])
        def stop_charging_point(cp_id):
            """Detiene un CP (pone fuera de servicio)"""
            with self.lock:
                exists = cp_id in self.charging_points
            if exists:
                try:
                    self.send_stop_command_to_cp(cp_id)
                    return jsonify({'success': True, 'message': f'Comando STOP enviado a {cp_id}'})
                except Exception:
                    logger.exception("Error enviando STOP")
                    return jsonify({'error': 'No se pudo enviar STOP'}), 500
            return jsonify({'error': 'CP no encontrado'}), 404
        
        @self.app.route('/api/charging_points/<cp_id>/resume', methods=['POST'])
        def resume_charging_point(cp_id):
            """Reanuda un CP (lo activa de nuevo)"""
            with self.lock:
                exists = cp_id in self.charging_points
            if exists:
                try:
                    self.send_resume_command_to_cp(cp_id)
                    return jsonify({'success': True, 'message': f'Comando RESUME enviado a {cp_id}'})
                except Exception:
                    logger.exception("Error enviando RESUME")
                    return jsonify({'error': 'No se pudo enviar RESUME'}), 500
            return jsonify({'error': 'CP no encontrado'}), 404
        
        @self.app.route('/api/supplies/active')
        def get_active_supplies():
            """Devuelve los suministros activos"""
            with self.lock:
                supplies = list(self.active_supplies.values())
            return jsonify(supplies)
        
        @self.app.route('/api/stats')
        def get_stats():
            """Devuelve estadísticas del sistema"""
            with self.lock:
                cps = list(self.charging_points.values())
                stats = {
                    'total_cps': len(cps),
                    'active_cps': sum(1 for cp in cps if cp['state'] == 'ACTIVATED'),
                    'supplying_cps': sum(1 for cp in cps if cp['state'] == 'SUPPLYING'),
                    'failed_cps': sum(1 for cp in cps if cp['state'] == 'FAILED'),
                    'stopped_cps': sum(1 for cp in cps if cp['state'] == 'STOPPED'),
                    'disconnected_cps': sum(1 for cp in cps if cp['state'] == 'DISCONNECTED'),
                    'active_supplies': len(self.active_supplies)
                }
            return jsonify(stats)

    def setup_socketio(self):
        """Configura los eventos de WebSocket"""
        
        @self.socketio.on('connect')
        def handle_connect():
            sid = request.sid
            logger.info(f"Cliente web conectado: {sid}")
            with self.lock:
                cps = list(self.charging_points.values())
            emit('system_status', {'charging_points': cps})
        
        @self.socketio.on('disconnect')
        def handle_disconnect():
            logger.info(f"Cliente web desconectado: {request.sid}")

    def update_cp_state(self, cp_id, state, **kwargs):
        """Actualiza el estado de un CP y notifica a los clientes web"""
        with self.lock:
            cp = self.charging_points.get(cp_id)
            if not cp:
                logger.warning(f"Tentativa de actualizar CP desconocido: {cp_id}")
                return
            cp['state'] = state
            cp['last_update'] = datetime.now().isoformat()
            
            # Actualizar campos adicionales
            for key, value in kwargs.items():
                cp[key] = value
            
            cp_snapshot = dict(cp)
        
        # Notificar a clientes web via WebSocket (fuera del lock)
        try:
            self.socketio.emit('cp_update', cp_snapshot)
        except Exception:
            logger.exception("Error emitiendo cp_update")
        
        # Actualizar en BD (si disponible)
        try:
            if self.db:
                self.db.update_charging_point_state(cp_id, state)
        except Exception:
            logger.exception("Error actualizando estado en BD")
        
        logger.info(f"CP {cp_id} actualizado a estado {state}")

    def handle_cp_registration(self, cp_id, location, price_kwh):
        """Maneja el registro de un nuevo CP o reconexión"""
        logger.info(f"Registro de CP: {cp_id} - {location}")
        
        # Verificar si existe en BD
        try:
            if self.db and not self.db.cp_exists(cp_id):
                # Registrar nuevo CP
                self.db.register_charging_point(cp_id, location, price_kwh)
                logger.info(f"Nuevo CP registrado en BD: {cp_id}")
        except Exception:
            logger.exception("Error comprobando/registrando CP en BD")
        
        # Actualizar estado local (con lock)
        with self.lock:
            if cp_id not in self.charging_points:
                self.charging_points[cp_id] = {
                    'cp_id': cp_id,
                    'location': location,
                    'price_kwh': price_kwh,
                    'state': 'ACTIVATED',
                    'current_consumption': 0,
                    'current_cost': 0,
                    'current_driver': None,
                    'last_update': datetime.now().isoformat()
                }
        
        # Actualizar/Notificar fuera del lock
        self.update_cp_state(cp_id, 'ACTIVATED', location=location, price_kwh=price_kwh)
        
        return True

    def handle_supply_request(self, driver_id, cp_id):
        """Maneja una solicitud de suministro"""
        logger.info(f"Solicitud de suministro: Driver {driver_id} -> CP {cp_id}")
        
        # Verificar que el CP existe
        with self.lock:
            cp = self.charging_points.get(cp_id)
        if not cp:
            logger.warning(f"CP {cp_id} no existe")
            self.notify_driver(driver_id, 'ERROR', f'El punto de recarga {cp_id} no existe')
            return False
        
        # Validaciones de estado
        if cp['state'] in ('DISCONNECTED', 'STOPPED', 'FAILED'):
            logger.warning(f"CP {cp_id} no disponible: {cp['state']}")
            self.notify_driver(driver_id, 'ERROR', f'El punto de recarga {cp_id} no está disponible ({cp["state"]})')
            return False
        
        if cp['state'] == 'SUPPLYING':
            logger.warning(f"CP {cp_id} ya está suministrando")
            self.notify_driver(driver_id, 'ERROR', f'El punto de recarga {cp_id} está ocupado')
            return False
        
        # Enviar comando al CP via socket (comprobar socket_server)
        if not self.socket_server:
            logger.error("SocketServer no disponible, no se puede autorizar suministro")
            self.notify_driver(driver_id, 'ERROR', 'Sistema no puede contactar con CPs (socket server caído)')
            return False
        
        try:
            success = self.socket_server.authorize_supply(cp_id, driver_id)
        except Exception:
            logger.exception("Error comunicando con SocketServer")
            success = False
        
        if success:
            supply_id = f"SUP_{datetime.now().strftime('%Y%m%d%H%M%S')}_{cp_id}_{driver_id}"
            supply = {
                'supply_id': supply_id,
                'cp_id': cp_id,
                'driver_id': driver_id,
                'start_time': datetime.now().isoformat(),
                'total_kwh': 0,
                'total_cost': 0,
                'status': 'AUTHORIZED'
            }
            with self.lock:
                self.active_supplies[supply_id] = supply
            
            self.update_cp_state(cp_id, 'AUTHORIZED', current_driver=driver_id)
            self.notify_driver(driver_id, 'SUCCESS', f'Autorizado en {cp_id}. Por favor, enchufe su vehículo')
            
            # Registrar en BD (si disponible)
            try:
                if self.db:
                    self.db.create_supply(supply_id, cp_id, driver_id)
            except Exception:
                logger.exception("Error creando supply en BD")
            
            return True
        else:
            self.notify_driver(driver_id, 'ERROR', f'No se pudo contactar con el CP {cp_id}')
            return False

    def handle_supply_start(self, cp_id, driver_id):
        """Maneja el inicio de un suministro (vehículo enchufado)"""
        logger.info(f"Inicio de suministro en CP {cp_id} para driver {driver_id}")
        
        self.update_cp_state(cp_id, 'SUPPLYING', current_driver=driver_id)
        self.notify_driver(driver_id, 'INFO', f'Suministro iniciado en {cp_id}')
        
        # Actualizar supply en BD y estructura (con lock)
        with self.lock:
            supply_id = None
            for sid, supply in self.active_supplies.items():
                if supply['cp_id'] == cp_id and supply['driver_id'] == driver_id:
                    supply['status'] = 'ACTIVE'
                    supply_id = sid
                    break
        try:
            if supply_id and self.db:
                self.db.update_supply_status(supply_id, 'ACTIVE')
        except Exception:
            logger.exception("Error actualizando supply en BD")

    def handle_supply_data(self, cp_id, consumption_kw, cost):
        """Maneja los datos de suministro en tiempo real"""
        with self.lock:
            cp = self.charging_points.get(cp_id)
            if not cp:
                logger.warning(f"Datos de suministro para CP desconocido: {cp_id}")
                return
            cp['current_consumption'] = consumption_kw
            cp['current_cost'] = cost
            cp['last_update'] = datetime.now().isoformat()
            cp_snapshot = {
                'cp_id': cp_id,
                'consumption': consumption_kw,
                'cost': cost,
                'driver_id': cp.get('current_driver')
            }
        
        # Notificar a clientes web (fuera del lock)
        try:
            self.socketio.emit('supply_data', cp_snapshot)
        except Exception:
            logger.exception("Error emitiendo supply_data")
        
        # Notificar al driver vía Kafka (si aplica)
        if cp_snapshot.get('driver_id'):
            try:
                self.notify_driver(cp_snapshot['driver_id'], 'SUPPLY_DATA', cp_snapshot)
            except Exception:
                logger.exception("Error notificando al driver por Kafka")

    def handle_supply_end(self, cp_id, driver_id, total_kwh, total_cost):
        """Maneja la finalización de un suministro"""
        logger.info(f"Fin de suministro en CP {cp_id}: {total_kwh}kWh, {total_cost}€")
        
        # Actualizar CP
        self.update_cp_state(cp_id, 'ACTIVATED', 
                            current_consumption=0, 
                            current_cost=0, 
                            current_driver=None)
        
        # Generar ticket
        ticket = self.generate_ticket(cp_id, driver_id, total_kwh, total_cost)
        
        # Enviar ticket al driver
        self.notify_driver(driver_id, 'TICKET', ticket)
        
        # Actualizar supply en BD y estructura (con lock)
        to_complete = None
        with self.lock:
            for supply_id, supply in list(self.active_supplies.items()):
                if supply['cp_id'] == cp_id and supply['driver_id'] == driver_id:
                    supply['status'] = 'COMPLETED'
                    supply['end_time'] = datetime.now().isoformat()
                    supply['total_kwh'] = total_kwh
                    supply['total_cost'] = total_cost
                    to_complete = supply_id
                    del self.active_supplies[supply_id]
                    break
        if to_complete:
            try:
                if self.db:
                    self.db.complete_supply(to_complete, total_kwh, total_cost)
            except Exception:
                logger.exception("Error completando supply en BD")

    def handle_cp_failure(self, cp_id, message):
        """Maneja una avería en un CP"""
        logger.warning(f"Avería en CP {cp_id}: {message}")
        
        # Si estaba suministrando, finalizar suministro
        with self.lock:
            cp = self.charging_points.get(cp_id)
        if cp and cp.get('state') == 'SUPPLYING':
            driver_id = cp.get('current_driver')
            if driver_id:
                self.notify_driver(driver_id, 'ERROR', f'Suministro interrumpido por avería en {cp_id}')
                
                # Finalizar suministro con los datos actuales
                self.handle_supply_end(
                    cp_id, driver_id,
                    cp.get('current_consumption', 0),
                    cp.get('current_cost', 0)
                )
        
        self.update_cp_state(cp_id, 'FAILED')
        
        # Registrar avería en BD (si disponible)
        try:
            if self.db:
                self.db.register_failure(cp_id, message)
        except Exception:
            logger.exception("Error registrando avería en BD")

    def handle_cp_recovery(self, cp_id):
        """Maneja la recuperación de un CP averiado"""
        logger.info(f"CP {cp_id} recuperado de avería")
        self.update_cp_state(cp_id, 'ACTIVATED')
        try:
            if self.db:
                self.db.resolve_failure(cp_id)
        except Exception:
            logger.exception("Error resolviendo avería en BD")

    def handle_cp_disconnection(self, cp_id):
        """Maneja la desconexión de un CP"""
        logger.warning(f"CP {cp_id} desconectado")
        
        with self.lock:
            cp = self.charging_points.get(cp_id)
        if cp and cp.get('state') == 'SUPPLYING':
            driver_id = cp.get('current_driver')
            if driver_id:
                self.notify_driver(driver_id, 'ERROR', f'CP {cp_id} desconectado durante suministro')
        
        self.update_cp_state(cp_id, 'DISCONNECTED',
                            current_consumption=0,
                            current_cost=0,
                            current_driver=None)

    def send_stop_command_to_cp(self, cp_id):
        """Envía comando STOP a un CP"""
        logger.info(f"Enviando comando STOP a {cp_id}")
        if self.socket_server:
            try:
                self.socket_server.send_command(cp_id, 'STOP')
            except Exception:
                logger.exception("Error enviando STOP por socket")
        else:
            logger.warning("SocketServer no disponible: salto envío STOP por socket")
        if self.kafka:
            try:
                self.kafka.send_cp_command(cp_id, 'STOP')
            except Exception:
                logger.exception("Error enviando STOP por Kafka")
        else:
            logger.warning("Kafka no disponible: salto envío STOP por Kafka")

    def send_resume_command_to_cp(self, cp_id):
        """Envía comando RESUME a un CP"""
        logger.info(f"Enviando comando RESUME a {cp_id}")
        if self.socket_server:
            try:
                self.socket_server.send_command(cp_id, 'RESUME')
            except Exception:
                logger.exception("Error enviando RESUME por socket")
        else:
            logger.warning("SocketServer no disponible: salto envío RESUME por socket")
        if self.kafka:
            try:
                self.kafka.send_cp_command(cp_id, 'RESUME')
            except Exception:
                logger.exception("Error enviando RESUME por Kafka")
        else:
            logger.warning("Kafka no disponible: salto envío RESUME por Kafka")

    def notify_driver(self, driver_id, msg_type, message):
        """Notifica a un driver via Kafka (si disponible)"""
        if not self.kafka:
            logger.warning(f"Kafka no disponible: no se puede notificar al driver {driver_id} ({msg_type})")
            return
        try:
            self.kafka.send_driver_notification(driver_id, msg_type, message)
        except Exception:
            logger.exception("Error enviando notificación al driver por Kafka")

    def generate_ticket(self, cp_id, driver_id, total_kwh, total_cost):
        """Genera un ticket de suministro"""
        with self.lock:
            cp = self.charging_points.get(cp_id, {'location': 'TBD', 'price_kwh': 0.0})
            location = cp.get('location', 'TBD')
            price_kwh = cp.get('price_kwh', 0.0)
        ticket = {
            'ticket_id': f"TKT_{datetime.now().strftime('%Y%m%d%H%M%S')}",
            'timestamp': datetime.now().isoformat(),
            'cp_id': cp_id,
            'location': location,
            'driver_id': driver_id,
            'total_kwh': round(total_kwh, 3),
            'price_kwh': price_kwh,
            'total_cost': round(total_cost, 2)
        }
        logger.info(f"Ticket generado: {ticket['ticket_id']}")
        return ticket

    def run(self):
        """Inicia todos los componentes del sistema"""
        try:
            # Iniciar servidor socket en thread (si está disponible)
            if self.socket_server:
                socket_thread = threading.Thread(target=self.socket_server.start, daemon=True)
                socket_thread.start()
            else:
                logger.warning("SocketServer no iniciado (faltó inicializar).")
            
            # Iniciar consumidores Kafka en threads (si está disponible)
            if self.kafka:
                kafka_thread = threading.Thread(target=self.kafka.start_consumers, daemon=True)
                kafka_thread.start()
            else:
                logger.warning("Kafka handler no iniciado (faltó inicializar).")
            
            # Iniciar servidor web (bloqueante)
            logger.info(f"Iniciando servidor web en puerto {self.web_port}...")
            self.socketio.run(self.app, 
                            host='0.0.0.0', 
                            port=self.web_port, 
                            debug=False,
                            use_reloader=False)
            
        except KeyboardInterrupt:
            logger.info("Deteniendo EV_Central...")
        except Exception as e:
            logger.error(f"Error en EV_Central: {e}", exc_info=True)
        finally:
            self.shutdown()

    def shutdown(self):
        """Cierra todos los componentes"""
        logger.info("Cerrando componentes...")
        try:
            if self.socket_server:
                try:
                    self.socket_server.stop()
                except Exception:
                    logger.exception("Error cerrando SocketServer")
        except Exception:
            logger.exception("Error comprobando SocketServer en shutdown")
        try:
            if self.kafka:
                try:
                    self.kafka.stop()
                except Exception:
                    logger.exception("Error parando KafkaHandler")
        except Exception:
            logger.exception("Error comprobando Kafka en shutdown")
        try:
            if self.db:
                try:
                    self.db.close()
                except Exception:
                    logger.exception("Error cerrando conexión a BD")
        except Exception:
            logger.exception("Error comprobando BD en shutdown")
        logger.info("EV_Central detenido")


if __name__ == "__main__":
    central = EVCentral()
    central.run()