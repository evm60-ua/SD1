"""
Charging Point Engine (EV_CP_E)
Gestiona la lógica de suministro y comunicación con Central
"""

import socket
import threading
import time
import logging
from datetime import datetime
from kafka import KafkaProducer, KafkaConsumer
import json

logger = logging.getLogger('CP_Engine')

# Caracteres de control del protocolo
STX = b'\x02'
ETX = b'\x03'
ACK = b'\x06'
NACK = b'\x15'

class ChargingPointEngine:
    def __init__(self, cp_id, location, price_kwh, central_ip, central_port, kafka_broker, engine_port):
        self.cp_id = cp_id
        self.location = location
        self.price_kwh = price_kwh
        self.central_ip = central_ip
        self.central_port = central_port
        self.kafka_broker = kafka_broker
        self.engine_port = engine_port
        
        # Estado del CP
        self.state = 'DISCONNECTED'  # DISCONNECTED, ACTIVATED, AUTHORIZED, SUPPLYING, STOPPED, FAILED
        self.current_driver = None
        self.current_consumption = 0.0
        self.current_cost = 0.0
        self.supply_start_time = None
        
        # Conexión con Central
        self.central_socket = None
        self.socket_lock = threading.Lock()
        
        # Control
        self.running = False
        self.is_failed = False
        self.supply_thread = None
        
        # Callback para UI updates
        self.update_callback = None
        
        # Kafka
        self.init_kafka()

    def init_kafka(self):
        """Inicializa Kafka producer y consumer"""
        try:
            self.kafka_producer = KafkaProducer(
                bootstrap_servers=[self.kafka_broker],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None
            )
            logger.info("Kafka producer inicializado")
        except Exception as e:
            logger.error(f"Error inicializando Kafka: {e}")
            self.kafka_producer = None

    def set_update_callback(self, callback):
        """Establece callback para actualizaciones de UI"""
        self.update_callback = callback

    def notify_ui_update(self):
        """Notifica actualización a la UI"""
        if self.update_callback:
            self.update_callback({
                'cp_id': self.cp_id,
                'state': self.state,
                'current_consumption': self.current_consumption,
                'current_cost': self.current_cost,
                'current_driver': self.current_driver
            })

    # Protocolo de comunicación Socket
    def calculate_lrc(self, data):
        """Calcula LRC (XOR de todos los bytes)"""
        lrc = 0
        for byte in data:
            lrc ^= byte
        return bytes([lrc])

    def build_message(self, data):
        """Construye mensaje con formato <STX><DATA><ETX><LRC>"""
        data_bytes = data.encode('utf-8')
        message = STX + data_bytes + ETX
        lrc = self.calculate_lrc(data_bytes + ETX)
        return message + lrc

    def send_message(self, data):
        """Envía mensaje a Central y espera ACK"""
        if not self.central_socket:
            logger.error("No hay conexión con Central")
            return False
        
        try:
            with self.socket_lock:
                message = self.build_message(data)
                self.central_socket.sendall(message)
                
                # Esperar ACK/NACK con timeout (evitar bloqueo indefinido)
                deadline = time.time() + 5.0
                while time.time() < deadline:
                    try:
                        response = self.central_socket.recv(1)
                    except socket.timeout:
                        continue
                    if not response:
                        logger.warning("Conexión cerrada por Central")
                        return False
                    if response == ACK:
                        return True
                    elif response == NACK:
                        logger.warning("Recibido NACK de Central")
                        return False
                    else:
                        logger.warning(f"Respuesta inesperada: {response.hex()}")
                        return False
                
                logger.warning("Timeout esperando ACK/NACK de Central")
                return False
        except Exception as e:
            logger.error(f"Error enviando mensaje: {e}")
            return False

    def receive_message(self):
        """Recibe mensaje de Central"""
        try:
            buffer = b''
            
            # Esperar STX (con manejo de timeout para no bloquear)
            while self.running:
                try:
                    byte = self.central_socket.recv(1)
                except socket.timeout:
                    continue
                if not byte:
                    return None
                if byte == STX:
                    buffer = STX
                    break
            
            # Leer hasta ETX + LRC
            while self.running:
                try:
                    byte = self.central_socket.recv(1)
                except socket.timeout:
                    continue
                if not byte:
                    return None
                buffer += byte
                
                if len(buffer) >= 4 and buffer[-2:-1] == ETX:
                    # Validar LRC
                    data = buffer[1:-2]
                    received_lrc = buffer[-1:]
                    calculated_lrc = self.calculate_lrc(data + ETX)
                    
                    if received_lrc == calculated_lrc:
                        try:
                            self.central_socket.sendall(ACK)
                        except:
                            pass
                        return data.decode('utf-8', errors='ignore')
                    else:
                        try:
                            self.central_socket.sendall(NACK)
                        except:
                            pass
                        return None
            
            return None
        except Exception as e:
            logger.error(f"Error recibiendo mensaje: {e}")
            return None

    def parse_message(self, message):
        """Parsea mensaje en formato: OPERATION#param1#param2#..."""
        parts = message.split('#')
        if len(parts) < 1:
            return None, []
        return parts[0], parts[1:]

    # Conexión y registro con Central
    def connect_to_central(self):
        """Conecta con Central y se registra"""
        max_retries = 5
        retry_delay = 5
        
        for attempt in range(max_retries):
            try:
                logger.info(f"Conectando con Central {self.central_ip}:{self.central_port} (intento {attempt + 1}/{max_retries})")
                
                self.central_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                self.central_socket.connect((self.central_ip, self.central_port))
                # fijar timeout corto para recv/send no bloqueantes
                self.central_socket.settimeout(2.0)
                
                logger.info("Conexión establecida con Central")
                
                # Registrarse
                register_msg = f"REGISTER#{self.cp_id}#{self.location}#{self.price_kwh}"
                if self.send_message(register_msg):
                    # Esperar respuesta
                    response = self.receive_message()
                    if response:
                        operation, params = self.parse_message(response)
                        if operation == "REGISTER_RESPONSE" and params[0] == "OK":
                            logger.info(f"CP {self.cp_id} registrado exitosamente en Central")
                            self.state = 'ACTIVATED'
                            self.notify_ui_update()
                            return True
                        else:
                            logger.error(f"Error en registro: {params[0] if params else 'Unknown'}")
                else:
                    logger.error("No se pudo enviar mensaje de registro")
                
                self.central_socket.close()
                self.central_socket = None
                
            except Exception as e:
                logger.error(f"Error conectando con Central: {e}")
                if self.central_socket:
                    self.central_socket.close()
                    self.central_socket = None
            
            if attempt < max_retries - 1:
                logger.info(f"Reintentando en {retry_delay} segundos...")
                time.sleep(retry_delay)
        
        logger.error("No se pudo conectar con Central después de varios intentos")
        self.state = 'DISCONNECTED'
        self.notify_ui_update()
        return False

    def listen_to_central(self):
        """Escucha comandos de Central"""
        while self.running and self.central_socket:
            try:
                message = self.receive_message()
                if message is None:
                    logger.warning("Conexión con Central perdida")
                    break
                
                operation, params = self.parse_message(message)
                logger.info(f"Comando recibido de Central: {operation}")
                
                if operation == "AUTHORIZE_SUPPLY":
                    # AUTHORIZE_SUPPLY#DRIVER_ID
                    if len(params) >= 1:
                        driver_id = params[0]
                        self.authorize_supply(driver_id)
                
                elif operation == "COMMAND":
                    # COMMAND#STOP o COMMAND#RESUME
                    if len(params) >= 1:
                        command = params[0]
                        if command == "STOP":
                            self.handle_stop_command()
                        elif command == "RESUME":
                            self.handle_resume_command()
                
                elif operation == "HEARTBEAT_ACK":
                    # Respuesta a heartbeat, no hacer nada
                    pass
                
                else:
                    logger.warning(f"Operación desconocida: {operation}")
            
            except Exception as e:
                logger.error(f"Error escuchando a Central: {e}", exc_info=True)
                break
        
        # Si salimos del loop, desconectamos
        if self.running:
            logger.warning("Desconectado de Central")
            self.state = 'DISCONNECTED'
            self.notify_ui_update()
            self.central_socket = None

    # Lógica de suministro
    def authorize_supply(self, driver_id):
        """Autoriza un suministro"""
        logger.info(f"Suministro autorizado para driver {driver_id}")
        
        if self.state != 'ACTIVATED':
            logger.warning(f"CP no está en estado ACTIVATED, estado actual: {self.state}")
            return
        
        self.current_driver = driver_id
        self.state = 'AUTHORIZED'
        self.notify_ui_update()
        
        logger.info(f"Esperando que driver {driver_id} enchufe el vehículo...")

    def plug_vehicle(self):
        """Simula que el conductor enchufa el vehículo"""
        if self.state != 'AUTHORIZED':
            logger.warning(f"CP no está autorizado, estado actual: {self.state}")
            return False
        
        logger.info(f"Vehículo enchufado, iniciando suministro...")
        
        # Notificar a Central
        msg = f"SUPPLY_START#{self.cp_id}#{self.current_driver}"
        if self.send_message(msg):
            self.state = 'SUPPLYING'
            self.supply_start_time = datetime.now()
            self.current_consumption = 0.0
            self.current_cost = 0.0
            self.notify_ui_update()
            
            # Iniciar thread de suministro
            self.supply_thread = threading.Thread(target=self.supply_loop, daemon=True)
            self.supply_thread.start()
            
            return True
        
        return False

    def supply_loop(self):
        """Loop de suministro que envía datos cada segundo"""
        logger.info("Iniciando loop de suministro")
        
        while self.running and self.state == 'SUPPLYING':
            try:
                # Simular consumo (entre 7-22 kW típico para carga rápida)
                import random
                kw_this_second = random.uniform(7.0, 22.0) / 3600  # Convertir a kWh por segundo
                
                self.current_consumption += kw_this_second
                self.current_cost = self.current_consumption * self.price_kwh
                
                # Enviar datos a Central
                msg = f"SUPPLY_DATA#{self.cp_id}#{self.current_consumption:.4f}#{self.current_cost:.2f}"
                self.send_message(msg)
                
                # Actualizar UI
                self.notify_ui_update()
                
                # Esperar 1 segundo
                time.sleep(1)
            
            except Exception as e:
                logger.error(f"Error en supply loop: {e}")
                break
        
        logger.info("Loop de suministro finalizado")

    def unplug_vehicle(self):
        """Simula que el conductor desenchufa el vehículo"""
        if self.state != 'SUPPLYING':
            logger.warning(f"CP no está suministrando, estado actual: {self.state}")
            return False
        
        logger.info("Vehículo desenchufado, finalizando suministro...")
        
        # Detener suministro
        self.state = 'ACTIVATED'
        
        # Notificar a Central
        msg = f"SUPPLY_END#{self.cp_id}#{self.current_driver}#{self.current_consumption:.4f}#{self.current_cost:.2f}"
        self.send_message(msg)
        
        logger.info(f"Suministro finalizado: {self.current_consumption:.3f} kWh, {self.current_cost:.2f} €")
        
        # Reset
        self.current_driver = None
        self.current_consumption = 0.0
        self.current_cost = 0.0
        self.supply_start_time = None
        
        self.notify_ui_update()
        
        return True

    def start_manual_supply(self):
        """Inicia un suministro manual (sin driver app)"""
        if self.state != 'ACTIVATED':
            logger.warning(f"CP no disponible para suministro manual, estado: {self.state}")
            return False
        
        logger.info("Iniciando suministro manual")
        self.current_driver = "MANUAL"
        self.state = 'AUTHORIZED'
        self.notify_ui_update()
        
        # Auto-enchufar después de 2 segundos
        time.sleep(2)
        return self.plug_vehicle()

    # Comandos de Central
    def handle_stop_command(self):
        """Maneja comando STOP de Central"""
        logger.warning("Recibido comando STOP de Central")
        
        # Si está suministrando, finalizar
        if self.state == 'SUPPLYING':
            self.unplug_vehicle()
        
        self.state = 'STOPPED'
        self.notify_ui_update()

    def handle_resume_command(self):
        """Maneja comando RESUME de Central"""
        logger.info("Recibido comando RESUME de Central")
        
        if self.state == 'STOPPED':
            self.state = 'ACTIVATED'
            self.notify_ui_update()

    # Simulación de averías
    def simulate_failure(self):
        """Simula una avería"""
        logger.warning("Simulando avería del CP")
        
        self.is_failed = True
        
        # Si está suministrando, detener inmediatamente
        if self.state == 'SUPPLYING':
            logger.error("Avería durante suministro, deteniendo...")
            self.state = 'FAILED'
            self.notify_ui_update()
            
            # Notificar finalización abrupta
            msg = f"SUPPLY_END#{self.cp_id}#{self.current_driver}#{self.current_consumption:.4f}#{self.current_cost:.2f}"
            self.send_message(msg)
        
        # Notificar avería a Central
        msg = f"FAILURE#{self.cp_id}#Simulated hardware failure"
        self.send_message(msg)
        
        self.state = 'FAILED'
        self.current_driver = None
        self.current_consumption = 0.0
        self.current_cost = 0.0
        
        self.notify_ui_update()

    def resolve_failure(self):
        """Resuelve una avería"""
        if not self.is_failed:
            return
        
        logger.info("Resolviendo avería del CP")
        
        self.is_failed = False
        
        # Notificar recuperación a Central
        msg = f"RECOVERY#{self.cp_id}"
        self.send_message(msg)
        
        self.state = 'ACTIVATED'
        self.notify_ui_update()

    # Control principal
    def start(self):
        """Inicia el engine"""
        self.running = True
        logger.info(f"Iniciando Engine del CP {self.cp_id}")
        
        # Conectar con Central
        if self.connect_to_central():
            # Escuchar comandos de Central
            self.listen_to_central()
        
        logger.info("Engine detenido")

    def stop(self):
        """Detiene el engine"""
        self.running = False
        
        if self.central_socket:
            try:
                self.central_socket.close()
            except:
                pass
        
        if self.kafka_producer:
            try:
                self.kafka_producer.close()
            except:
                pass
        
        logger.info("Engine cerrado")
