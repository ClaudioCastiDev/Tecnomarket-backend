package cl.duoc.pedidos360_backend.messaging.producer;

import cl.duoc.pedidos360_backend.config.TecnomarketKafkaProperties;
import cl.duoc.pedidos360_backend.messaging.event.PedidoEvento;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Productor Kafka del ciclo de vida de los pedidos. Es la ÚNICA clase de
 * pedidos que publica en
 * Kafka: el servicio de negocio solo llama a {@link #publicar}.
 * <p>
 * Key = pedidoId: todos los eventos de un mismo pedido van a la misma partición
 * y se leen en
 * orden (creado -> confirmado / rechazado), mientras pedidos distintos se
 * reparten entre las
 * 3 particiones.
 * <p>
 * Manejo de errores (mismo criterio que la publicación en RabbitMQ): el envío
 * es asíncrono y el
 * resultado queda en el log (partición y offset, o el motivo del fallo). Un
 * fallo de Kafka
 * NUNCA se propaga: el pedido ya quedó guardado, y fallar la petición HTTP
 * haría creer al
 * cliente que no se creó. Con max.block.ms=3000, si Kafka está caído no se
 * bloquea más de 3 s.
 */
@Component
public class PedidoKafkaPublisher {

    private static final Logger log = LoggerFactory.getLogger(PedidoKafkaPublisher.class);

    private final KafkaTemplate<String, PedidoEvento> kafkaTemplate;
    private final String topico;

    public PedidoKafkaPublisher(KafkaTemplate<String, PedidoEvento> kafkaTemplate, TecnomarketKafkaProperties props) {
        this.kafkaTemplate = kafkaTemplate;
        this.topico = props.topics().pedidos();
    }

    public void publicar(PedidoEvento evento) {
        String key = String.valueOf(evento.pedidoId());
        try {
            kafkaTemplate.send(topico, key, evento).whenComplete((resultado, error) -> {
                if (error == null) {
                    RecordMetadata metadata = resultado.getRecordMetadata();
                    log.info("Evento {} publicado en Kafka: topico={} particion={} offset={} pedidoId={}",
                            evento.tipo(), metadata.topic(), metadata.partition(), metadata.offset(), key);
                } else {
                    log.error("Kafka no confirmó el evento {} del pedido {}: {}", evento.tipo(), key,
                            error.getMessage());
                }
            });
        } catch (RuntimeException e) {
            // send() puede fallar de inmediato (por ejemplo, sin brokers tras
            // max.block.ms).
            log.error("No se pudo enviar a Kafka el evento {} del pedido {}: {}", evento.tipo(), key, e.getMessage());
        }
    }
}