evcharging/
├── central/
│ ├── data/
│ │ ├── cps.json
│ │ └── drivers.json
│ ├── src/main/java/es/ua/ev/central/
│ │ ├── kafka/
│ │ │ └── KafkaConsumerManager.java (9+ cambios)
│ │ ├── model/
│ │ │ ├── CentralData.java (9+ cambios)
│ │ │ ├── ChargingPoint.java (1 cambio)
│ │ │ └── CP.java (1 cambio)
│ │ ├── ui/
│ │ │ └── CentralHttpU.java (9+ cambios)
│ │ ├── CentralLogger.java (1 cambio)
│ │ ├── CentralServer.java (9+ cambios)
│ │ └── SocketHandler.java (6 cambios)
│ └── target/
│ ├── Dockerfile
│ └── pom.xml
├── cp/
│ ├── src/main/java/es/ua/ev/cp/
│ │ ├── kafka/
│ │ │ ├── KafkaCpConsumer.java (9+ cambios)
│ │ │ └── KafkaCpProducer.java (9+ cambios)
│ │ ├── model/
│ │ │ └── CpData.java (1 cambio)
│ │ ├── GpHttpUi.java (9+ cambios)
│ │ └── Main.java (1 cambio)
│ └── target/
│ ├── Dockerfile
│ └── pom.xml
├── driver/
│ ├── src/main/java/es/ua/ev/driver/
│ │ ├── kafka/
│ │ │ └── DriverKafkaProducer.java (8 cambios)
│ │ ├── model/
│ │ │ └── CpData.java
│ │ ├── Driver.java (1 cambio)
│ │ ├── DriverHttpUi.java
│ │ └── Main.java (1 cambio)
│ └── target/
│ ├── Dockerfile
│ └── pom.xml
├── docker-compose.yml
└── README.txt
