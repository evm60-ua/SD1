"""
Socket Server para comunicación con Charging Points
Protocolo: <STX><DATA><ETX><LRC>
"""

import socket
import threading
import logging
import struct
import json
from datetime import datetime

logger = logging.getLogger('SocketServer')

# Caracteres de control
STX = b'\x02'  # Start of Text
ETX = b'\x03'  # End of Text
ACK = b'\x06'  # Acknowledge
NACK = b'\x15' # Negative Acknowledge

class SocketServer:
    def __init__(self, port, central):
        self.port = port
        self.central = central
        self.server_socket = None
        self.running = False
        self.cp_connections = {}  # {cp_id: socket}
        self.connection_locks = {}  # {cp_id: lock}

    def calculate_lrc(self, data):
        """Calcula LRC (XOR de todos los bytes)"""
        lrc = 0
        for byte in data:
            lrc ^= byte
        return bytes([lrc])

    def validate_message(self, message):
        """Valida un mensaje con LRC"""
        if len(message) < 4:  # STX + al menos 1 byte + ETX + LRC
            return False, None
        
        if message[0:1] != STX or message[-2:-1] != ETX:
            return False, None
        
        data = message[1:-2]  # Sin STX, ETX, LRC
        received_lrc = message[-1:]
        calculated_lrc = self.calculate_lrc(data + ETX)
        
        if received_lrc != calculated_lrc:
            logger.warning(f"LRC inválido. Esperado: {calculated_lrc.hex()}, Recibido: {received_lrc.hex()}")
            return False, None
        
        return True, data.decode('utf-8', errors='ignore')

    def build_message(self, data):
        """Construye un mensaje con formato <STX><DATA><ETX><LRC>"""
        data_bytes = data.encode('utf-8')
        message = STX + data_bytes + ETX
        lrc = self.calculate_lrc(data_bytes + ETX)
        return message + lrc

    def send_message(self, conn, data):
        """Envía un mensaje y espera ACK/NACK"""
        try:
            message = self.build_message(data)
            conn.sendall(message)
            
            # Esperar ACK/NACK
            response = conn.recv(1)
            if response == ACK:
                return True
            elif response == NACK:
                logger.warning("Recibido NACK")
                return False
            else:
                logger.warning(f"Respuesta inesperada: {response.hex()}")
                return False
        except Exception as e:
            logger.error(f"Error enviando mensaje: {e}")
            return False

    def receive_message(self, conn):
        """Recibe un mensaje y envía ACK/NACK"""
        try:
            # asegurar timeout para no bloquear recv() indefinidamente
            conn.settimeout(1.0)
            # Leer hasta encontrar STX
            buffer = b''
            while self.running:
                try:
                    byte = conn.recv(1)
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
                    byte = conn.recv(1)
                except socket.timeout:
                    continue
                if not byte:
                    return None
                buffer += byte
                
                # Verificar si hemos recibido ETX + LRC
                if len(buffer) >= 4 and buffer[-2:-1] == ETX:
                    # Validar mensaje
                    valid, data = self.validate_message(buffer)
                    if valid:
                        try:
                            conn.sendall(ACK)
                        except:
                            pass
                        return data
                    else:
                        try:
                            conn.sendall(NACK)
                        except:
                            pass
                        return None
            
            return None
        except Exception as e:
            logger.error(f"Error recibiendo mensaje: {e}")
            return None

    def parse_message(self, message):
        """Parsea un mensaje en formato: OPERATION#campo1#campo2#...#campoN"""
        parts = message.split('#')
        if len(parts) < 1:
            return None, []
        return parts[0], parts[1:]

    def handle_client(self, conn, addr):
        """Maneja la conexión con un cliente (CP)"""
        logger.info(f"Nueva conexión desde {addr}")
        cp_id = None
        
        try:
            while self.running:
                # Recibir mensaje
                data = self.receive_message(conn)
                if data is None:
                    break
                
                logger.debug(f"Mensaje recibido de {addr}: {data}")
                
                # Parsear mensaje
                operation, params = self.parse_message(data)
                
                # Procesar según operación
                if operation == "REGISTER":
                    # REGISTER#CP_ID#LOCATION#PRICE_KWH
                    if len(params) >= 3:
                        cp_id = params[0]
                        location = params[1]
                        price_kwh = float(params[2])
                        
                        # Si ya había una conexión para este CP, cerrarla (reconexión)
                        old_conn = self.cp_connections.get(cp_id)
                        if old_conn and old_conn is not conn:
                            try:
                                old_conn.close()
                            except:
                                pass
                        
                        # Registrar conexión y lock
                        self.cp_connections[cp_id] = conn
                        self.connection_locks.setdefault(cp_id, threading.Lock())
                        
                        # Registrar en central
                        success = self.central.handle_cp_registration(cp_id, location, price_kwh)
                        
                        # Responder
                        response = "OK" if success else "ERROR"
                        self.send_message(conn, f"REGISTER_RESPONSE#{response}")
                
                elif operation == "HEARTBEAT":
                    # HEARTBEAT#CP_ID#STATUS
                    if len(params) >= 2:
                        cp_id = params[0]
                        status = params[1]  # OK / KO
                        
                        if status == "KO":
                            self.central.handle_cp_failure(cp_id, "Heartbeat failed")
                        
                        # Responder
                        self.send_message(conn, "HEARTBEAT_ACK")
                
                elif operation == "SUPPLY_START":
                    # SUPPLY_START#CP_ID#DRIVER_ID
                    if len(params) >= 2:
                        cp_id = params[0]
                        driver_id = params[1]
                        self.central.handle_supply_start(cp_id, driver_id)
                        self.send_message(conn, "SUPPLY_START_ACK")
                
                elif operation == "SUPPLY_DATA":
                    # SUPPLY_DATA#CP_ID#CONSUMPTION_KW#COST
                    if len(params) >= 3:
                        cp_id = params[0]
                        consumption = float(params[1])
                        cost = float(params[2])
                        self.central.handle_supply_data(cp_id, consumption, cost)
                        self.send_message(conn, "SUPPLY_DATA_ACK")
                
                elif operation == "SUPPLY_END":
                    # SUPPLY_END#CP_ID#DRIVER_ID#TOTAL_KWH#TOTAL_COST
                    if len(params) >= 4:
                        cp_id = params[0]
                        driver_id = params[1]
                        total_kwh = float(params[2])
                        total_cost = float(params[3])
                        self.central.handle_supply_end(cp_id, driver_id, total_kwh, total_cost)
                        self.send_message(conn, "SUPPLY_END_ACK")
                
                elif operation == "FAILURE":
                    # FAILURE#CP_ID#MESSAGE
                    if len(params) >= 2:
                        cp_id = params[0]
                        message = params[1] if len(params) > 1 else "Unknown failure"
                        self.central.handle_cp_failure(cp_id, message)
                        self.send_message(conn, "FAILURE_ACK")
                
                elif operation == "RECOVERY":
                    # RECOVERY#CP_ID
                    if len(params) >= 1:
                        cp_id = params[0]
                        self.central.handle_cp_recovery(cp_id)
                        self.send_message(conn, "RECOVERY_ACK")
                
                else:
                    logger.warning(f"Operación desconocida: {operation}")
                    self.send_message(conn, f"ERROR#Unknown operation: {operation}")
        
        except Exception as e:
            logger.error(f"Error manejando cliente {addr}: {e}", exc_info=True)
        
        finally:
            # Limpiar conexión
            if cp_id:
                logger.info(f"CP {cp_id} desconectado")
                if cp_id in self.cp_connections:
                    del self.cp_connections[cp_id]
                self.central.handle_cp_disconnection(cp_id)
            
            conn.close()
            logger.info(f"Conexión cerrada con {addr}")

    def authorize_supply(self, cp_id, driver_id):
        """Envía autorización de suministro a un CP"""
        if cp_id not in self.cp_connections:
            logger.warning(f"CP {cp_id} no está conectado")
            return False
        
        try:
            with self.connection_locks[cp_id]:
                conn = self.cp_connections[cp_id]
                message = f"AUTHORIZE_SUPPLY#{driver_id}"
                return self.send_message(conn, message)
        except Exception as e:
            logger.error(f"Error autorizando suministro en {cp_id}: {e}")
            return False

    def send_command(self, cp_id, command):
        """Envía un comando a un CP (STOP, RESUME)"""
        if cp_id not in self.cp_connections:
            logger.warning(f"CP {cp_id} no está conectado")
            return False
        
        try:
            with self.connection_locks[cp_id]:
                conn = self.cp_connections[cp_id]
                message = f"COMMAND#{command}"
                return self.send_message(conn, message)
        except Exception as e:
            logger.error(f"Error enviando comando {command} a {cp_id}: {e}")
            return False

    def start(self):
        """Inicia el servidor socket"""
        try:
            self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.server_socket.bind(('0.0.0.0', self.port))
            self.server_socket.listen(10)
            self.running = True
            
            logger.info(f"Servidor Socket escuchando en puerto {self.port}")
            
            while self.running:
                try:
                    conn, addr = self.server_socket.accept()
                    client_thread = threading.Thread(
                        target=self.handle_client,
                        args=(conn, addr),
                        daemon=True
                    )
                    client_thread.start()
                except Exception as e:
                    if self.running:
                        logger.error(f"Error aceptando conexión: {e}")
        
        except Exception as e:
            logger.error(f"Error en servidor socket: {e}", exc_info=True)
        finally:
            self.stop()

    def stop(self):
        """Detiene el servidor socket"""
        self.running = False
        
        # Cerrar todas las conexiones de CPs
        for cp_id, conn in list(self.cp_connections.items()):
            try:
                conn.close()
            except:
                pass
        
        self.cp_connections.clear()
        
        # Cerrar socket del servidor
        if self.server_socket:
            try:
                self.server_socket.close()
            except:
                pass
        
        logger.info("Servidor Socket detenido")