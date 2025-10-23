"""
Kafka Handler para Driver Application
"""

import os
import time
import threading
import uuid
import json
import logging
from datetime import datetime
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError

logger = logging.getLogger('DriverKafka')

class DriverKafkaHandler:
    def __init__(self, broker, driver_id, app):
        self.broker = broker
        self.driver_id = driver_id
        self.app = app
        self.producer = None
        self.running = False
        self._threads = []
        # instance id para diferenciar réplicas (puede venir por env o HOSTNAME)
        self.instance_id = os.getenv('DRIVER_INSTANCE') or os.getenv('HOSTNAME') or str(uuid.uuid4())[:8]
        
        # Topics
        self.TOPIC_DRIVER_REQUESTS = 'driver-requests'
        self.TOPIC_SUPPLY_STATUS = 'supply-status'
        self.TOPIC_SYSTEM_EVENTS = 'system-events'
        
        self.init_producer()

    def init_producer(self):
        """Inicializa el productor de Kafka con retries/backoff"""
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=[self.broker],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all',
                retries=5,
                retry_backoff_ms=500,
                request_timeout_ms=20000
            )
            logger.info("Productor Kafka inicializado")
        except Exception as e:
            logger.error(f"Error inicializando productor Kafka: {e}")
            self.producer = None

    def request_supply(self, cp_id):
        """Envía una petición de suministro"""
        if not self.producer:
            logger.error("Productor Kafka no disponible")
            return False
        
        try:
            request = {
                'timestamp': datetime.now().isoformat(),
                'driver_id': self.driver_id,
                'cp_id': cp_id,
                'type': 'SUPPLY_REQUEST'
            }
            
            future = self.producer.send(
                self.TOPIC_DRIVER_REQUESTS,
                key=self.driver_id,
                value=request
            )
            future.get(timeout=10)
            
            logger.info(f"Petición de suministro enviada para {cp_id}")
            return True
        
        except KafkaError as e:
            logger.error(f"Error enviando petición: {e}")
            return False
        except Exception as e:
            logger.exception("Error inesperado en request_supply")
            return False

    def consume_supply_status(self):
        """Consume notificaciones de estado de suministro (reconexión automática)"""
        while self.running:
            try:
                # group_id incluye instancia para evitar colisiones; si quieres balanceo, usa solo driver_id
                group_id = f"driver-{self.driver_id}-{self.instance_id}"
                consumer = KafkaConsumer(
                    self.TOPIC_SUPPLY_STATUS,
                    bootstrap_servers=[self.broker],
                    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                    auto_offset_reset='latest',
                    enable_auto_commit=True,
                    group_id=group_id,
                    consumer_timeout_ms=1000,
                    reconnect_backoff_ms=500,
                    reconnect_backoff_max_ms=30000,
                    session_timeout_ms=30000
                )
                
                logger.info("Consumidor de estado de suministro iniciado (group_id=%s)", group_id)
                
                for message in consumer:
                    if not self.running:
                        break
                    
                    try:
                        notification = message.value
                        
                        # Solo procesar notificaciones para este driver (si vienen mezcladas)
                        if notification.get('driver_id') == self.driver_id:
                            msg_type = notification.get('type')
                            msg_content = notification.get('message') or notification
                            
                            logger.info(f"Notificación recibida: {msg_type}")
                            
                            # Pasar a la aplicación
                            try:
                                self.app.handle_notification(msg_type, msg_content)
                            except Exception:
                                logger.exception("Error entregando notificación a la app")
                    
                    except Exception:
                        logger.exception("Error procesando mensaje de supply-status")
                
                try:
                    consumer.close()
                except Exception:
                    pass
            except Exception:
                logger.exception("Error en consumidor de supply-status, reintentando en 2s")
                time.sleep(2)

    def consume_system_events(self):
        """Consume eventos del sistema (reconexión automática)"""
        while self.running:
            try:
                group_id = f"driver-{self.driver_id}-system-{self.instance_id}"
                consumer = KafkaConsumer(
                    self.TOPIC_SYSTEM_EVENTS,
                    bootstrap_servers=[self.broker],
                    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                    auto_offset_reset='latest',
                    enable_auto_commit=True,
                    group_id=group_id,
                    consumer_timeout_ms=1000,
                    reconnect_backoff_ms=500,
                    reconnect_backoff_max_ms=30000,
                    session_timeout_ms=30000
                )
                
                logger.info("Consumidor de eventos del sistema iniciado (group_id=%s)", group_id)
                
                for message in consumer:
                    if not self.running:
                        break
                    
                    try:
                        event = message.value
                        event_type = event.get('type')
                        
                        if event_type == 'CP_LIST_UPDATE':
                            cps = event.get('data', {}).get('charging_points', [])
                            try:
                                self.app.update_available_cps(cps)
                            except Exception:
                                logger.exception("Error actualizando lista de CPs en la app")
                    
                    except Exception:
                        logger.exception("Error procesando mensaje de system-events")
                
                try:
                    consumer.close()
                except Exception:
                    pass
            except Exception:
                logger.exception("Error en consumidor de system-events, reintentando en 2s")
                time.sleep(2)

    def start_consumers(self):
        """Inicia todos los consumidores (threads)"""
        if self.running:
            return
        self.running = True
        
        supply_thread = threading.Thread(
            target=self.consume_supply_status,
            daemon=True,
            name=f"KafkaSupplyStatus-{self.instance_id}"
        )
        supply_thread.start()
        self._threads.append(supply_thread)
        
        system_thread = threading.Thread(
            target=self.consume_system_events,
            daemon=True,
            name=f"KafkaSystemEvents-{self.instance_id}"
        )
        system_thread.start()
        self._threads.append(system_thread)
        
        logger.info("Consumidores Kafka iniciados")

    def stop(self):
        """Detiene todos los consumidores y el productor"""
        self.running = False
        
        # esperar threads
        for t in self._threads:
            try:
                if t.is_alive():
                    t.join(timeout=2)
            except Exception:
                pass
        
        if self.producer:
            try:
                self.producer.flush()
                self.producer.close()
            except Exception:
                pass
        
        logger.info("Kafka handler detenido")
