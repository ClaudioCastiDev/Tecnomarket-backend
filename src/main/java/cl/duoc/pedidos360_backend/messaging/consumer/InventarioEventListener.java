package cl.duoc.pedidos360_backend.messaging.consumer;

import cl.duoc.pedidos360_backend.messaging.event.InventarioEvento;
import cl.duoc.pedidos360_backend.service.PedidoService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Consumidor Kafka del dominio INVENTARIO: recibe el resultado del descuento de
 * stock que
 * publica productos y actualiza el estado del pedido (PENDIENTE -> CONFIRMADO o
 * RECHAZADO).
 *
 * <h2>Consumer group "pedidos-estado"</h2>
 * Con concurrency=3 hay 3 consumidores en el grupo, uno por partición, que
 * procesan en
 * paralelo. Mensajería lee el mismo tópico con OTRO grupo y recibe todos los
 * eventos de forma
 * independiente.
 *
 * <h2>Confirmación (offset) y errores</h2>
 * El offset se confirma después de procesar cada mensaje (ack-mode record). Si
 * este método
 * lanza una excepción, el error handler de {@code KafkaErrorConfig} decide:
 * <ul>
 * <li>{@link EventoInvalidoException} (JSON malformado o sin datos
 * obligatorios): directo al DLT.</li>
 * <li>Cualquier otra (ej. BD caída): reintentos acotados y luego DLT.</li>
 * </ul>
 * Se recibe el mensaje como texto y se convierte aquí (igual que los
 * consumidores de RabbitMQ):
 * así un JSON malformado llega al código y se clasifica, en vez de fallar
 * dentro del contenedor.
 * <p>
 * Esta clase solo traduce Kafka -> negocio: la regla de qué estado tomar vive
 * en
 * {@link PedidoService#aplicarResultadoInventario}.
 */
@Component
public class InventarioEventListener {

    private static final Logger log = LoggerFactory.getLogger(InventarioEventListener.class);

    private final PedidoService pedidoService;
    private final JsonMapper jsonMapper;

    public InventarioEventListener(PedidoService pedidoService, JsonMapper jsonMapper) {
        this.pedidoService = pedidoService;
        this.jsonMapper = jsonMapper;
    }

    @KafkaListener(id = "inventario-listener", topics = "${tecnomarket.kafka.topics.inventario}", groupId = "${tecnomarket.kafka.consumer-groups.estado}")
    public void onInventario(ConsumerRecord<String, String> record) {
        log.info("Evento de inventario recibido: particion={} offset={} key={}",
                record.partition(), record.offset(), record.key());

        InventarioEvento evento = leer(record.value());
        PedidoService.ResultadoInventario resultado = pedidoService.aplicarResultadoInventario(evento);

        log.info("Pedido {}: {} (evento {} de '{}')", evento.pedidoId(), resultado, evento.tipo(),
                evento.producto());
    }

    private InventarioEvento leer(String json) {
        if (json == null || json.isBlank()) {
            throw new EventoInvalidoException("mensaje vacío");
        }
        InventarioEvento evento;
        try {
            evento = jsonMapper.readValue(json, InventarioEvento.class);
        } catch (JacksonException e) {
            throw new EventoInvalidoException("el cuerpo no es un InventarioEvento en JSON");
        }
        if (evento.pedidoId() == null) {
            throw new EventoInvalidoException("falta pedidoId");
        }
        if (evento.tipo() == null) {
            throw new EventoInvalidoException("falta tipo");
        }
        return evento;
    }
}