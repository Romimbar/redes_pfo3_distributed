# PFO3 - Rediseño como Sistema Distribuido (Cliente-Servidor)

README - PFO3: Sistema Distribuido Cliente-Servidor
Descripción del proyecto

Este proyecto transforma un sistema monolítico en un sistema distribuido usando Python y sockets, con la siguiente arquitectura:

Cliente: envía tareas al servidor y recibe resultados.
Servidor: recibe tareas del cliente y las distribuye a los workers mediante RabbitMQ.
Workers: procesan las tareas y envían los resultados a la cola de resultados.
RabbitMQ: gestiona la comunicación entre servidor y workers.
Arquitectura lista para ampliarse con balanceador de carga, almacenamiento distribuido (PostgreSQL, S3) y clientes web/móviles.
El flujo: cliente -> server (socket) -> RabbitMQ (tasks) -> worker -> RabbitMQ (results) -> server -> cliente.


Diagrama de la estrucutra

+----------------+          +----------------+          +----------------+
|                |          |                |          |                |
|    Cliente     | <------> |    Servidor    | <------> |     Worker     |
|  (Python)      |  Socket  |  (Python)      |  Rabbit  |  (Python)      |
|                |          |                |  MQ      |                |
+----------------+          +----------------+          +----------------+
                                     |
                                     |
                               +-------------+
                               |  RabbitMQ   |
                               | (Message    |
                               |  Queue)     |
                               +-------------+
                               
                               

Requisitos previos

Python 3.9+

pip

Docker Desktop (para levantar RabbitMQ)

Visual Studio Code 



Preparación del proyecto

Clonar el repositorio:

git clone <URL_DEL_REPOSITORIO>
cd pfo3-distributed


Crear y activar un entorno virtual:

python -m venv venv
.\venv\Scripts\Activate.ps1


Instalar dependencias de Python:

pip install -r requirements.txt


Si no tenés requirements.txt, instalar manualmente:

pip install pika

Levantar RabbitMQ con Docker


Levantar RabbitMQ:

docker-compose -f docker-compose-rabbit.yml up -d


Verificar que esté corriendo:

docker ps --format "table {{.Names}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}"


RabbitMQ debe estar Up en los puertos 5672 (AMQP) y 15672 (web).

Acceder a la interfaz web (opcional):

http://localhost:15672

Usuario/Clave: guest / guest


Ejecutar el sistema
1️⃣ Servidor

En VS Code (terminal con venv activo):

python .\server\server.py



2️⃣ Worker

En otra terminal con venv activo:

python .\worker\worker.py



3️⃣ Cliente

En otra terminal con venv activo:

python .\client\client.py


El cliente envía tareas y recibe resultados desde los workers.


Detalles del proyecto

Sockets: comunicación cliente-servidor.

RabbitMQ: cola tasks y results para distribuir y recibir resultados.

Workers: procesan tareas concurrentemente.



Configuración flexible:

Puerto del servidor: 6000

RabbitMQ URL por defecto: amqp://guest:guest@localhost:5672/

Extensible: se puede agregar balanceador de carga, base de datos PostgreSQL y almacenamiento S3 en el futuro.



Comandos útiles de Docker

Ver contenedores corriendo:

docker ps

Detener RabbitMQ:

docker-compose -f docker-compose-rabbit.yml down


Limpiar contenedores/volúmenes no usados:

docker system prune -a



Conclusión

Este proyecto demuestra un sistema distribuido básico:

El servidor no procesa directamente las tareas, sino que delega a los workers mediante RabbitMQ.

El cliente puede conectarse de forma remota para enviar tareas.

La arquitectura es escalable: se pueden agregar más workers y balanceadores sin cambiar la lógica del cliente o del servidor.
