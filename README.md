# Sistema de Mensajería IoT con RabbitMQ/CloudAMQP

## Descripción del Proyecto

Este proyecto implementa un sistema de mensajería distribuida utilizando RabbitMQ alojado en CloudAMQP. El sistema demuestra diferentes patrones de mensajería (fanout, topic, work queues) con aplicaciones IoT, incluyendo productores, consumidores y trabajadores.

## Características Principales

- **Conexión Segura**: Utiliza AMQPS para comunicación encriptada con CloudAMQP
- **Múltiples Patrones de Mensajería**:
  - **Fanout**: Broadcasting a todos los suscriptores
  - **Topic**: Enrutamiento basado en patrones y claves
  - **Work Queues**: Distribución de tareas entre múltiples trabajadores
- **Formato Profesional**: Utiliza Rich para presentación elegante en terminal
- **Manejo Robusto de Errores**: Gestión de conexiones y excepciones
- **Documentación Completa**: Código ampliamente documentado en español

## Estructura del Proyecto

```
iot/
├── producer.py           # Productor con patrón Fanout (broadcast)
├── listener.py           # Consumidor con patrón Fanout
├── teproducer.py         # Productor con patrón Topic (enrutamiento)
├── telistener.py         # Consumidor con patrón Topic
├── subscriber1.py        # Productor de tareas para Work Queues
├── worker.py             # Trabajador para procesamiento de tareas
├── producer_1.ipynb      # Notebook Jupyter con análisis y visualización
├── requirements.txt      # Dependencias del proyecto
└── README.md            # Este archivo
```

## Requisitos del Sistema

- Python 3.7 o superior
- Acceso a internet (para conectar a CloudAMQP)
- Terminal compatible con formato Rich

## Instalación

### 1. Clonar o descargar el proyecto

```bash
cd ~/Documents/maestria/iot
```

### 2. Instalar dependencias

```bash
pip install -r requirements.txt
```

Las dependencias incluyen:
- `pika>=1.3.0` - Cliente Python para RabbitMQ
- `rich>=13.0.0` - Formato profesional para terminal

## Uso de los Scripts

### 1. Patrón Fanout (Broadcasting)

Este patrón envía mensajes a TODOS los suscriptores conectados.

**Ejecutar el productor:**
```bash
python producer.py
```

**Ejecutar consumidores (en diferentes terminales):**
```bash
python listener.py
```

Cada listener recibirá una copia del mensaje.

---

### 2. Patrón Topic (Enrutamiento por Temas)

Este patrón permite suscripciones selectivas basadas en patrones de claves.

**Ejecutar el productor:**
```bash
# Sintaxis: python teproducer.py <routing_key> <"mensaje">
python teproducer.py sistema.error "Error crítico en la base de datos"
python teproducer.py sensor.temperatura "Temperatura: 25°C"
python teproducer.py app.info "Aplicación iniciada correctamente"
```

**Ejecutar consumidores con diferentes patrones:**
```bash
# Recibir todos los errores
python telistener.py "*.error"

# Recibir todos los mensajes de sistema
python telistener.py "sistema.*"

# Recibir todos los mensajes de sensores
python telistener.py "sensor.#"

# Recibir múltiples patrones
python telistener.py "sistema.error" "app.error"
```

**Símbolos comodín:**
- `*` (asterisco) = sustituye exactamente una palabra
- `#` (almohadilla) = sustituye cero o más palabras

---

### 3. Work Queues (Colas de Trabajo)

Este patrón distribuye tareas entre múltiples trabajadores para balanceo de carga.

**Ejecutar el productor de tareas:**
```bash
python subscriber1.py
```

Este script enviará 10 tareas a la cola con diferentes niveles de complejidad.

**Ejecutar trabajadores (en diferentes terminales):**
```bash
# Terminal 1
python worker.py

# Terminal 2
python worker.py

# Terminal 3 (opcional)
python worker.py
```

**También puedes usar el Notebook:**
- Ejecutar `producer_1.ipynb` en Jupyter para enviar tareas con visualización

Las tareas se distribuirán automáticamente entre los workers disponibles.

---

## Ejemplos de Uso

### Ejemplo 1: Sistema de Alertas Globales

```bash
# Terminal 1: Listener para alertas
python listener.py

# Terminal 2: Enviar alerta
python producer.py
```

### Ejemplo 2: Sistema de Logs por Categoría

```bash
# Terminal 1: Logs de errores
python telistener.py "*.error"

# Terminal 2: Logs de sistema
python telistener.py "sistema.*"

# Terminal 3: Enviar diferentes logs
python teproducer.py sistema.error "Fallo en conexión BD"
python teproducer.py app.warning "Memoria alta"
python teproducer.py sensor.info "Lectura normal"
```

### Ejemplo 3: Procesamiento Distribuido de Tareas

```bash
# Terminal 1: Enviar tareas a la cola
python subscriber1.py

# Terminales 2, 3, 4: Iniciar workers
python worker.py

# Alternativamente, usar Jupyter Notebook
jupyter notebook producer_1.ipynb
```

## Arquitectura del Sistema

### Patrón Fanout
```
Producer → Exchange (fanout) → Cola 1 → Listener 1
                              → Cola 2 → Listener 2
                              → Cola 3 → Listener 3
```

### Patrón Topic
```
Producer → Exchange (topic) → Cola 1 (binding: *.error) → Listener 1
         (routing: sistema.error)
                              → Cola 2 (binding: sistema.*) → Listener 2
                              (no match)
```

### Work Queues
```
Producer → Cola (durable) → Worker 1
                          → Worker 2
                          → Worker 3
(distribución round-robin)
```

## Características Técnicas

### Conexión y Seguridad
- Protocolo: AMQPS (TLS/SSL)
- Servidor: CloudAMQP (possum.lmq.cloudamqp.com)
- Autenticación: URL con credenciales embebidas

### Colas y Mensajes
- **Colas Durables**: Sobreviven a reinicios del servidor
- **Mensajes Persistentes**: Almacenados en disco
- **QoS**: Prefetch configurado para balanceo eficiente
- **ACK Manual**: Confirmación después de procesamiento exitoso

### Formato de Salida
- Tablas profesionales con Rich
- Paneles informativos
- Barras de progreso para procesamiento
- Códigos de color según nivel de gravedad
- Estadísticas en tiempo real

## Solución de Problemas

### Error de Conexión
```
✗ Error al conectar con CloudAMQP: ...
```
**Solución**: Verificar conexión a internet y credenciales en la URL.

### Módulos No Encontrados
```
ModuleNotFoundError: No module named 'pika'
```
**Solución**: Ejecutar `pip install -r requirements.txt`

### Puerto Bloqueado
**Solución**: CloudAMQP usa puertos estándar (5671 para AMQPS). Verificar firewall.

## Documentación Adicional

### Recursos de Aprendizaje
- [RabbitMQ Tutorials](https://www.rabbitmq.com/getstarted.html)
- [Pika Documentation](https://pika.readthedocs.io/)
- [Rich Documentation](https://rich.readthedocs.io/)
- [CloudAMQP Documentation](https://www.cloudamqp.com/docs/)

### Patrones de Mensajería
- **Fanout**: Ideal para notificaciones globales, broadcasting
- **Topic**: Ideal para logs, eventos categorizados, pub/sub selectivo
- **Work Queues**: Ideal para procesamiento distribuido, balanceo de carga

## Autor

Sistema IoT - Maestría  
Noviembre 2025

## Licencia

Este proyecto es para fines educativos en el contexto de la maestría.
