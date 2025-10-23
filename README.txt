EVCharging/
│
├── docker-compose.yml
├── README.md
│
├── central/
│   ├── Dockerfile
│   ├── requirements.txt (si usas Python)
│   ├── src/
│   │   ├── main.py
│   │   ├── socket_server.py
│   │   ├── kafka_consumer.py
│   │   ├── kafka_producer.py
│   │   ├── database.py
│   │   └── web/
│   │       ├── index.html
│   │       ├── styles.css
│   │       └── app.js
│   └── logs/
│
├── charging_point/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── src/
│   │   ├── main.py
│   │   ├── engine.py (EV_CP_E)
│   │   ├── monitor.py (EV_CP_M)
│   │   ├── kafka_handler.py
│   │   └── web/
│   │       ├── index.html
│   │       ├── styles.css
│   │       └── app.js
│   └── logs/
│
├── driver/
│   ├── Dockerfile
│   ├── requirements.txt / package.json
│   ├── services_drv1.txt
│   ├── services_drv2.txt
│   ├── src/
│   │   ├── main.py
│   │   ├── kafka_handler.py
│   │   └── web/
│   │       ├── index.html
│   │       ├── styles.css
│   │       └── app.js
│   └── logs/
│
├── init-mongo.js
└── scripts/
    ├── start.sh
    ├── stop.sh
    └── logs.sh