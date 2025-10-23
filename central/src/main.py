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
        
        # Inicializar componentes
        logger.info("Iniciando EV_Central...")
        
        # Base de datos
        self.db = Database(self.mongodb_uri)
        
        # Servidor Socket para CPs
        self.socket_server = SocketServer(self.listen_port, self)
        
        # Kafka para comunicación asíncrona
        self.kafka = KafkaHandler(self.kafka_broker, self)
        
        # Flask para interfaz web
        self.app = Flask(__name__, 
                         template_folder='web',
                         static_folder='web')
        CORS(self.app)
        self.socketio = SocketIO(self.app, cors_allowed_origins="*")
        
        self.setup_routes()
        self.setup_socketio()
        
        # Cargar CPs desde BD
        self.load_charging_points()
        
        logger.info(f"EV_Central inicializado en puerto {self.listen_port}")
        logger.info(f"Interfaz web disponible en puerto {self.web_port}")

    def load_charging_points(self):
        """Carga los puntos de recarga desde la base de datos"""
        try:
            cps = self.db.get_all_charging_points()
            for cp in cps:
                cp_id = cp['cp_id']
                self.charging_points[cp_id] = {
                    'cp_id': cp_id,
                    'location': cp['location'],
                    'price_kwh': cp['price_kwh'],
                    'state': 'DISCONNECTED',
                    'current_consumption': 0,
                    'current_cost': 0,
                    'current_driver': None,
                    'last_update': None
                }
            logger.info(f"Cargados {len(self.charging_points)} puntos de recarga")
        except Exception as e:
            logger.error(f"Error cargando CPs desde BD: {e}")

    def setup_routes(self):
        """Configura las rutas HTTP"""
        
        @self.app.route('/')
        def index():
            """Página principal con panel de monitorización"""
            return render_template('index.html')
        
        @self.app.route('/api/charging_points')
        def get_charging_points():
            """Devuelve el estado de todos los CPs"""
            return jsonify(list(self.charging_points.values()))
        
        @self.app.route('/api/charging_points/<cp_id>')
        def get_charging_point(cp_id):
            """Devuelve el estado de un CP específico"""
            if cp_id in self.charging_points:
                return jsonify(self.charging_points[cp_id])
            return jsonify({'error': 'CP no encontrado'}), 404
        
        @self.app.route('/api/charging_points/<cp_id>/stop', methods=['POST'])
        def stop_charging_point(cp_id):
            """Detiene un CP (pone fuera de servicio)"""
            if cp_id in self.charging_points:
                self.send_stop_command_to_cp(cp_id)
                return jsonify({'success': True, 'message': f'Comando STOP enviado a {cp_id}'})
            return jsonify({'error': 'CP no encontrado'}), 404
        
        @self.app.route('/api/charging_points/<cp_id>/resume', methods=['POST'])
        def resume_charging_point(cp_id):
            """Reanuda un CP (lo activa de nuevo)"""
            if cp_id in self.charging_points:
                self.send_resume_command_to_cp(cp_id)
                return jsonify({'success': True, 'message': f'Comando RESUME enviado a {cp_id}'})
            return jsonify({'error': 'CP no encontrado'}), 404
        
        @self.app.route('/api/supplies/active')
        def get_active_supplies():
            """Devuelve los suministros activos"""
            return jsonify(list(self.active_supplies.values()))
        
        @self.app.route('/api/stats')
        def get_stats():
            """Devuelve estadísticas del sistema"""
            stats = {
                'total_cps': len(self.charging_points),
                'active_cps': sum(1 for cp in self.charging_points.values() if cp['state'] == 'ACTIVATED'),
                'supplying_cps': sum(1 for cp in self.charging_points.values() if cp['state'] == 'SUPPLYING'),
                'failed_cps': sum(1 for cp in self.charging_points.values() if cp['state'] == 'FAILED'),
                'stopped_cps': sum(1 for cp in self.charging_points.values() if cp['state'] == 'STOPPED'),
                'disconnected_cps': sum(1 for cp in self.charging_points.values() if cp['state'] == 'DISCONNECTED'),
                'active_supplies': len(self.active_supplies)
            }
            return jsonify(stats)

    def setup_socketio(self):
        """Configura los eventos de WebSocket"""
        
        @self.socketio.on('connect')
        def handle_connect():
            logger.info(f"Cliente web conectado: {request.sid}")
            emit('system_status', {'charging_points': list(self.charging_points.values())})
        
        @self.socketio.on('disconnect')
        def handle_disconnect():
            logger.info(f"Cliente web desconectado: {request.sid}")

    def update_cp_state(self, cp_id, state, **kwargs):
        """Actualiza el estado de un CP y notifica a los clientes web"""
        if cp_id in self.charging_points:
            self.charging_points[cp_id]['state'] = state
            self.charging_points[cp_id]['last_update'] = datetime.now().isoformat()
            
            # Actualizar campos adicionales
            for key, value in kwargs.items():
                self.charging_points[cp_id][key] = value
            
            # Notificar a clientes web via WebSocket
            self.socketio.emit('cp_update', self.charging_points[cp_id])
            
            # Actualizar en BD
            self.db.update_charging_point_state(cp_id, state)
            
            logger.info(f"CP {cp_id} actualizado a estado {state}")

    def handle_cp_registration(self, cp_id, location, price_kwh):
        """Maneja el registro de un nuevo CP o reconexión"""
        logger.info(f"Registro de CP: {cp_id} - {location}")
        
        # Verificar si existe en BD
        if not self.db.cp_exists(cp_id):
            # Registrar nuevo CP
            self.db.register_charging_point(cp_id, location, price_kwh)
            logger.info(f"Nuevo CP registrado: {cp_id}")
        
        # Actualizar estado local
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
        else:
            self.update_cp_state(cp_id, 'ACTIVATED', location=location, price_kwh=price_kwh)
        
        return True

    def handle_supply_request(self, driver_id, cp_id):
        """Maneja una solicitud de suministro"""
        logger.info(f"Solicitud de suministro: Driver {driver_id} -> CP {cp_id}")
        
        # Verificar que el CP existe
        if cp_id not in self.charging_points:
            logger.warning(f"CP {cp_id} no existe")
            self.notify_driver(driver_id, 'ERROR', f'El punto de recarga {cp_id} no existe')
            return False
        
        cp = self.charging_points[cp_id]
        
        # Verificar estado del CP
        if cp['state'] == 'DISCONNECTED':
            logger.warning(f"CP {cp_id} está desconectado")
            self.notify_driver(driver_id, 'ERROR', f'El punto de recarga {cp_id} está desconectado')
            return False
        
        if cp['state'] == 'STOPPED':
            logger.warning(f"CP {cp_id} está fuera de servicio")
            self.notify_driver(driver_id, 'ERROR', f'El punto de recarga {cp_id} está fuera de servicio')
            return False
        
        if cp['state'] == 'FAILED':
            logger.warning(f"CP {cp_id} está averiado")
            self.notify_driver(driver_id, 'ERROR', f'El punto de recarga {cp_id} está averiado')
            return False
        
        if cp['state'] == 'SUPPLYING':
            logger.warning(f"CP {cp_id} ya está suministrando")
            self.notify_driver(driver_id, 'ERROR', f'El punto de recarga {cp_id} está ocupado')
            return False
        
        # CP disponible, solicitar autorización
        logger.info(f"CP {cp_id} disponible, solicitando autorización...")
        self.notify_driver(driver_id, 'INFO', f'Solicitando autorización al CP {cp_id}...')
        
        # Enviar comando al CP via socket
        success = self.socket_server.authorize_supply(cp_id, driver_id)
        
        if success:
            # Crear registro de suministro
            supply_id = f"SUP_{datetime.now().strftime('%Y%m%d%H%M%S')}_{cp_id}_{driver_id}"
            self.active_supplies[supply_id] = {
                'supply_id': supply_id,
                'cp_id': cp_id,
                'driver_id': driver_id,
                'start_time': datetime.now().isoformat(),
                'total_kwh': 0,
                'total_cost': 0,
                'status': 'AUTHORIZED'
            }
            
            self.update_cp_state(cp_id, 'AUTHORIZED', current_driver=driver_id)
            self.notify_driver(driver_id, 'SUCCESS', f'Autorizado en {cp_id}. Por favor, enchufe su vehículo')
            
            # Registrar en BD
            self.db.create_supply(supply_id, cp_id, driver_id)
            
            return True
        else:
            self.notify_driver(driver_id, 'ERROR', f'No se pudo contactar con el CP {cp_id}')
            return False

    def handle_supply_start(self, cp_id, driver_id):
        """Maneja el inicio de un suministro (vehículo enchufado)"""
        logger.info(f"Inicio de suministro en CP {cp_id} para driver {driver_id}")
        
        self.update_cp_state(cp_id, 'SUPPLYING', current_driver=driver_id)
        self.notify_driver(driver_id, 'INFO', f'Suministro iniciado en {cp_id}')
        
        # Actualizar supply en BD
        for supply_id, supply in self.active_supplies.items():
            if supply['cp_id'] == cp_id and supply['driver_id'] == driver_id:
                supply['status'] = 'ACTIVE'
                self.db.update_supply_status(supply_id, 'ACTIVE')
                break

    def handle_supply_data(self, cp_id, consumption_kw, cost):
        """Maneja los datos de suministro en tiempo real"""
        if cp_id in self.charging_points:
            cp = self.charging_points[cp_id]
            cp['current_consumption'] = consumption_kw
            cp['current_cost'] = cost
            cp['last_update'] = datetime.now().isoformat()
            
            # Notificar a clientes web
            self.socketio.emit('supply_data', {
                'cp_id': cp_id,
                'consumption': consumption_kw,
                'cost': cost,
                'driver_id': cp.get('current_driver')
            })
            
            # Notificar al driver
            if cp.get('current_driver'):
                self.notify_driver(cp['current_driver'], 'SUPPLY_DATA', {
                    'cp_id': cp_id,
                    'consumption': consumption_kw,
                    'cost': cost
                })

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
        
        # Actualizar supply en BD
        for supply_id, supply in list(self.active_supplies.items()):
            if supply['cp_id'] == cp_id and supply['driver_id'] == driver_id:
                supply['status'] = 'COMPLETED'
                supply['end_time'] = datetime.now().isoformat()
                supply['total_kwh'] = total_kwh
                supply['total_cost'] = total_cost
                
                self.db.complete_supply(supply_id, total_kwh, total_cost)
                del self.active_supplies[supply_id]
                break

    def handle_cp_failure(self, cp_id, message):
        """Maneja una avería en un CP"""
        logger.warning(f"Avería en CP {cp_id}: {message}")
        
        # Si estaba suministrando, finalizar suministro
        if self.charging_points[cp_id]['state'] == 'SUPPLYING':
            driver_id = self.charging_points[cp_id].get('current_driver')
            if driver_id:
                self.notify_driver(driver_id, 'ERROR', f'Suministro interrumpido por avería en {cp_id}')
                
                # Finalizar suministro con los datos actuales
                self.handle_supply_end(
                    cp_id, driver_id,
                    self.charging_points[cp_id]['current_consumption'],
                    self.charging_points[cp_id]['current_cost']
                )
        
        self.update_cp_state(cp_id, 'FAILED')
        
        # Registrar avería en BD
        self.db.register_failure(cp_id, message)

    def handle_cp_recovery(self, cp_id):
        """Maneja la recuperación de un CP averiado"""
        logger.info(f"CP {cp_id} recuperado de avería")
        self.update_cp_state(cp_id, 'ACTIVATED')
        self.db.resolve_failure(cp_id)

    def handle_cp_disconnection(self, cp_id):
        """Maneja la desconexión de un CP"""
        logger.warning(f"CP {cp_id} desconectado")
        
        # Si estaba suministrando, notificar al driver
        if self.charging_points[cp_id]['state'] == 'SUPPLYING':
            driver_id = self.charging_points[cp_id].get('current_driver')
            if driver_id:
                self.notify_driver(driver_id, 'ERROR', f'CP {cp_id} desconectado durante suministro')
        
        self.update_cp_state(cp_id, 'DISCONNECTED',
                            current_consumption=0,
                            current_cost=0,
                            current_driver=None)

    def send_stop_command_to_cp(self, cp_id):
        """Envía comando STOP a un CP"""
        logger.info(f"Enviando comando STOP a {cp_id}")
        self.socket_server.send_command(cp_id, 'STOP')
        self.kafka.send_cp_command(cp_id, 'STOP')

    def send_resume_command_to_cp(self, cp_id):
        """Envía comando RESUME a un CP"""
        logger.info(f"Enviando comando RESUME a {cp_id}")
        self.socket_server.send_command(cp_id, 'RESUME')
        self.kafka.send_cp_command(cp_id, 'RESUME')

    def notify_driver(self, driver_id, msg_type, message):
        """Notifica a un driver via Kafka"""
        self.kafka.send_driver_notification(driver_id, msg_type, message)

    def generate_ticket(self, cp_id, driver_id, total_kwh, total_cost):
        """Genera un ticket de suministro"""
        cp = self.charging_points[cp_id]
        ticket = {
            'ticket_id': f"TKT_{datetime.now().strftime('%Y%m%d%H%M%S')}",
            'timestamp': datetime.now().isoformat(),
            'cp_id': cp_id,
            'location': cp['location'],
            'driver_id': driver_id,
            'total_kwh': round(total_kwh, 3),
            'price_kwh': cp['price_kwh'],
            'total_cost': round(total_cost, 2)
        }
        logger.info(f"Ticket generado: {ticket['ticket_id']}")
        return ticket

    def run(self):
        """Inicia todos los componentes del sistema"""
        try:
            # Iniciar servidor socket en thread
            socket_thread = threading.Thread(target=self.socket_server.start, daemon=True)
            socket_thread.start()
            
            # Iniciar consumidores Kafka en threads
            kafka_thread = threading.Thread(target=self.kafka.start_consumers, daemon=True)
            kafka_thread.start()
            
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
        self.socket_server.stop()
        self.kafka.stop()
        self.db.close()
        logger.info("EV_Central detenido")


if __name__ == "__main__":
    central = EVCentral()
    central.run()
