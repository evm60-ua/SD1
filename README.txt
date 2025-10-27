EVCharging/
 ├── central/
 │    ├── data/
 │    │    ├── cps.json
 │    │    └── drivers.json
 │    ├── src/
 │    │    └── main/java/es/ua/ev/central/
 │    │         ├── CentralServer.java
 │    │         ├── SocketHandler.java
 │    │         ├── KafkaConsumerManager.java
 │    │         └── WebInterface.java
 │    ├── Dockerfile
 │    └── pom.xml
 ├── cp/
 │    ├── src/main/java/es/ua/ev/cp/
 │    │         ├── Engine.java
 │    │         ├── Monitor.java
 │    │         └── SocketClient.java
 │    ├── Dockerfile
 │    └── pom.xml
 ├── driver/
 │    ├── src/main/java/es/ua/ev/driver/
 │    │         └── DriverApp.java
 │    ├── Dockerfile
 │    └── pom.xml
 └── docker-compose.yml
