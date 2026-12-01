# TecnoMarket · Microservicio de pedidos

Microservicio de pedidos de **TecnoMarket**, una tienda en línea de productos tecnológicos construida con arquitectura de microservicios en AWS. Registra los pedidos en su propia base de datos, publica el evento `PedidoCreado` en RabbitMQ para que el resto del sistema continúe el trabajo de forma asíncrona, y usa **Kafka** para conocer el resultado del inventario (pedido confirmado o rechazado) y publicar el ciclo de vida de cada pedido.

Proyecto académico · Desarrollo Cloud Native I (Duoc UC).

## Repositorios del proyecto

| Componente | Repositorio |
| --- | --- |
| **Pedidos** (este repositorio) | [Tecnomarket-backend](https://github.com/ClaudioCastiDev/Tecnomarket-backend) |
| Productos y stock | [Tecnomarket-productos](https://github.com/ClaudioCastiDev/Tecnomarket-productos) |
| Mensajería y administración de RabbitMQ | [Tecnomarket-mensajeria](https://github.com/ClaudioCastiDev/Tecnomarket-mensajeria) |
| Clúster Kafka y administración de tópicos | [Tecnomarket-kafka-admin](https://github.com/ClaudioCastiDev/Tecnomarket-kafka-admin) |
| Frontend (Angular) | [Tecnomarket-frontend](https://github.com/ClaudioCastiDev/Tecnomarket-frontend) |

> El proyecto nació como *Pedidos360*, nombre que se conserva en algunos recursos de AWS y en los servicios de la EC2.

## Arquitectura

```mermaid
flowchart LR
    U["Cliente"] --> FE["Frontend Angular (Amplify)"]
    FE -- "Authorization Code + PKCE" --> COG["Amazon Cognito"]
    FE -- "JWT" --> GW["AWS API Gateway"]
    GW -. "valida JWT" .-> COG
    GW --> PED["Pedidos (este repo)"]
    GW --> PROD["Productos"]
    GW --> MSG["Mensajería"]
    GW --> KA["Admin Kafka"]
    PED --> DBP[("RDS MySQL pedidos")]
    PROD --> DBR[("RDS MySQL productos")]
    PED -- "PedidoCreado" --> MQ{{"RabbitMQ (clúster de 2 nodos)"}}
    MQ -- "q.stock" --> PROD
    MQ -- "q.ticket / q.notificaciones" --> MSG
    PROD -- "inventario.eventos" --> K{{"Kafka (3 brokers)"}}
    PED -- "pedidos.eventos" --> K
    K -- "grupo pedidos-estado" --> PED
    K -- "grupo mensajeria-analitica" --> MSG
    KA -. "administra tópicos" .-> K
```

Decisiones principales:

- **Base de datos por servicio.** Pedidos y productos tienen su propia base en Amazon RDS (MySQL); ningún servicio accede a la base de otro.
- **Comunicación asíncrona.** Pedidos no llama directamente a productos: publica un evento y responde al cliente de inmediato. Si productos está lento o detenido, la compra no falla y el mensaje espera en la cola.
- **RabbitMQ para tareas, Kafka para eventos.** RabbitMQ entrega cada tarea (descontar stock, generar ticket) a un solo consumidor. Kafka guarda el historial de eventos para que varios consumer groups lo lean de forma independiente y se pueda releer. Kafka se agregó sin modificar ninguna integración de RabbitMQ.
- **Defensa en profundidad.** El JWT se valida dos veces: en API Gateway y de nuevo en cada microservicio (firma, emisor, vigencia, `token_use` y `client_id`).
- **Configuración externa.** Las credenciales de base de datos y de RabbitMQ se leen de variables de entorno, fuera del repositorio.

## Qué hace este servicio

1. Recibe `POST /api/pedidos` con el JWT del usuario.
2. Guarda el pedido en estado **`PENDIENTE`**.
3. Publica el evento en RabbitMQ tres veces, con el mismo `messageId`, hacia stock, ticket y notificación.
4. Publica `PEDIDO_CREADO` en Kafka.
5. Responde al cliente con **201**, sin esperar el procesamiento posterior.
6. Cuando productos informa el resultado por Kafka, cambia el pedido a **`CONFIRMADO`** o **`RECHAZADO`** (con el motivo) y publica `PEDIDO_CONFIRMADO` o `PEDIDO_RECHAZADO`.

```mermaid
stateDiagram-v2
    [*] --> PENDIENTE: POST /api/pedidos
    PENDIENTE --> CONFIRMADO: STOCK_DESCONTADO
    PENDIENTE --> RECHAZADO: STOCK_RECHAZADO (con motivo)
```

Si RabbitMQ o Kafka fallan después de guardar el pedido, el pedido **no se revierte**: se registra el error en los logs y el cliente recibe su respuesta.

## Seguridad

El servicio es un *resource server* OAuth 2.0 (Spring Security) que valida los tokens emitidos por Amazon Cognito. Como los access tokens de Cognito no incluyen el claim `aud`, se implementó un validador propio que verifica `client_id`, además del emisor, la firma (claves JWKS del user pool) y la vigencia.

| Operación | Requisito de acceso |
| --- | --- |
| `GET /api/pedidos`, `GET /api/pedidos/{id}` | Scope `rs-api-pedidos/pedidos-read` |
| `POST /api/pedidos` | Scope `rs-api-pedidos/pedidos-write` |
| `DELETE /api/pedidos/{id}` | Grupo `admin` (rol `ADMIN`) |

- Token ausente, alterado o vencido → **401**.
- Token válido sin el permiso necesario → **403**.

## Mensajería con RabbitMQ (productor)

Este servicio es el **productor**. Publica en dos exchanges:

| Exchange | Tipo | Routing key | Cola | Consumidor |
| --- | --- | --- | --- | --- |
| `tecnomarket.pedidos.direct` | direct | `pedido.stock` | `q.stock` | Productos: descuenta el stock |
| `tecnomarket.pedidos.direct` | direct | `pedido.ticket` | `q.ticket` | Mensajería: genera el ticket |
| `tecnomarket.eventos.topic` | topic | `pedido.#`, `producto.#` | `q.notificaciones` | Mensajería: notificación |

Cada cola principal declara su *dead letter exchange* (`tecnomarket.dlx`), por lo que un mensaje rechazado termina en su cola de errores (`*.dlq`).

La publicación usa confirmaciones del broker (*publisher confirms*), mensajes obligatorios (`mandatory`) y retornos, de modo que un mensaje no enrutable queda registrado en los logs.

Los nombres de exchanges, colas y routing keys se definen solo en el bloque `tecnomarket.rabbit` del `application.yml` y se leen mediante clases de propiedades tipadas. El detalle está en [MENSAJERIA.md](MENSAJERIA.md).

## Eventos en Kafka

Los tópicos los crea [Tecnomarket-kafka-admin](https://github.com/ClaudioCastiDev/Tecnomarket-kafka-admin); sus nombres, el consumer group, la DLT y los reintentos se definen solo en el bloque `tecnomarket.kafka` del `application.yml`.

### Productor: `tecnomarket.pedidos.eventos`

3 particiones, 3 réplicas, retención de 7 días.

| Evento | Cuándo |
| --- | --- |
| `PEDIDO_CREADO` | Al guardar el pedido |
| `PEDIDO_CONFIRMADO` | Cuando productos descontó el stock |
| `PEDIDO_RECHAZADO` | Cuando productos rechazó el pedido |

- **Key = `pedidoId`.** Todos los eventos de un pedido quedan en la misma partición y se leen en orden (creado → confirmado o rechazado). Pedidos distintos se reparten entre las 3 particiones.
- **Campos del evento:** `eventoId` (UUID, para descartar duplicados), `tipo`, `pedidoId`, `producto`, `cantidad`, `clienteSub`, `estado`, `motivo` y `fecha`.
- **Configuración del productor:** `acks=all` con `min.insync.replicas=2` del tópico (el evento queda en al menos 2 brokers), idempotencia activada, compresión `lz4`, lotes de 16 KB y `linger.ms` 5.
- **Kafka nunca bloquea la compra.** El envío es asíncrono, `max.block.ms` está en 3 s y un fallo solo se registra en el log.

### Consumidor: `tecnomarket.inventario.eventos`

`InventarioEventListener` (`@KafkaListener`) recibe el resultado que publica productos (`STOCK_DESCONTADO` o `STOCK_RECHAZADO`) y delega la regla en `PedidoService`.

- **Consumer group `pedidos-estado`** con `concurrency: 3`: un consumidor por partición. Mensajería lee el mismo tópico con otro grupo y recibe todos los eventos por su cuenta.
- **Confirmación por registro** (`ack-mode: record`, sin auto-commit): el offset se confirma después de procesar cada mensaje.
- **Idempotencia.** Kafka entrega "al menos una vez". El estado solo cambia si el pedido sigue `PENDIENTE`; un evento repetido no lo modifica.
- **Manejo de errores (`KafkaErrorConfig`).** El mensaje se recibe como texto y se convierte en el listener.

| Situación | Acción |
| --- | --- |
| JSON malformado o evento sin `pedidoId` / `tipo` | Directo a `tecnomarket.inventario.eventos.DLT`, sin reintentar |
| Error técnico (por ejemplo, base de datos caída) | 2 reintentos con 1 s de espera; luego a la DLT |

El mensaje llega a la DLT en la misma partición del original, tal cual llegó y con la causa en los headers (`kafka_dlt-exception-message`), para revisarlo en Kafka UI. Cada reintento y cada envío a la DLT queda en el log con tópico, partición, offset y causa.

## Stack

Java 17 · Spring Boot 4.1 · Spring Security (OAuth 2.0 Resource Server) · Spring AMQP · Spring Kafka · Spring Data JPA · MySQL · Maven

## Ejecución local

Requisitos: Java 17, un broker RabbitMQ, el clúster Kafka de [Tecnomarket-kafka-admin](https://github.com/ClaudioCastiDev/Tecnomarket-kafka-admin) y un user pool de Amazon Cognito para validar los tokens.

Con el perfil `local` no se necesita MySQL: usa una base H2 en memoria que se crea en cada arranque.

```bash
./mvnw spring-boot:run -Dspring-boot.run.profiles=local
```

Sin ese perfil, las credenciales de base de datos (`DB_URL`, `DB_USER`, `DB_PASSWORD`), de RabbitMQ (`RABBIT_USER`, `RABBIT_PASS`) y la dirección de Kafka (`KAFKA_BOOTSTRAP_SERVERS`, por defecto `localhost:9092,localhost:9093,localhost:9094`) se leen de variables de entorno (ver `src/main/resources/application.yml`).

## Pruebas

```bash
./mvnw test
```

31 pruebas con JUnit 5, Mockito y Spring Security Test. Cubren las reglas de seguridad (401 y 403), la publicación de eventos en RabbitMQ y Kafka, la lógica del servicio (incluido el cambio de estado idempotente) y el consumidor Kafka (evento válido, JSON malformado, datos faltantes y error técnico). Las pruebas no necesitan un Kafka real.

Resultado conjunto de los cinco repositorios: 195 pruebas automatizadas, 0 fallos.

## Despliegue

| Componente | Dónde corre |
| --- | --- |
| Pedidos (8081), productos (8082), mensajería (8083) y administración de Kafka (8084) | Instancia **Amazon EC2** (t3.large), como servicios de `systemd` con reinicio automático |
| Bases de datos de pedidos y productos | **Amazon RDS (MySQL)** |
| RabbitMQ (2 nodos en clúster) | **Docker Compose** en la misma EC2; el puerto AMQP no se expone a internet |
| Kafka (3 ZooKeeper + 3 brokers) y Kafka UI | **Docker Compose** en la misma EC2; puertos publicados solo en `127.0.0.1` (Kafka UI se abre con túnel SSH) |
| API Manager | **AWS API Gateway** (HTTP API, stage `test`): 17 rutas, todas con el autorizador JWT de Cognito, y CORS limitado a los orígenes del frontend |
| Frontend | **AWS Amplify Hosting** |
| Identidad (IDaaS) | **Amazon Cognito** |

Rutas de este servicio en el gateway: `GET` y `POST /api/pedidos`, `GET` y `DELETE /api/pedidos/{id}`.

> El proyecto corre en AWS Academy Learner Lab, entorno que detiene los recursos al finalizar cada sesión, por lo que no hay una URL pública permanente.

## Limitaciones conocidas y mejoras propuestas

| Limitación | Mejora propuesta |
| --- | --- |
| Todos los servicios, RabbitMQ y Kafka corren en una sola EC2: es un punto único de falla. | Auto Scaling Group con Application Load Balancer en varias zonas, y servicios administrados (Amazon MQ, Amazon MSK, RDS Multi-AZ). |
| Los puertos 8081–8084 están abiertos en el Security Group para que API Gateway llegue a la EC2 (cada servicio igual valida el JWT). | VPC Link de API Gateway hacia un balanceador privado, sin puertos públicos. |
| Si Kafka está caído, el evento no se publica y el pedido puede quedar `PENDIENTE`. | Patrón *transactional outbox*: guardar el evento en la base de datos y publicarlo después. |
| Las colas de RabbitMQ son clásicas y residen en un solo nodo del clúster. | Migrar a *quorum queues*, replicadas entre nodos. |
| El ticket se genera aunque el descuento de stock falle. | Patrón Saga con evento de compensación. |
| Una petición con datos inválidos responde 403 en lugar de 400. | Permitir la ruta `/error` en la configuración de seguridad. |
| Credenciales en archivos de entorno de la instancia. | AWS Secrets Manager o Parameter Store. |

## Autores

Claudio Castillo · [GitHub](https://github.com/ClaudioCastiDev) · [LinkedIn](https://www.linkedin.com/in/claudiocastillo-)
Santiago Lopez