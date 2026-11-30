package cl.duoc.pedidos360_backend.messaging;

import cl.duoc.pedidos360_backend.config.TecnomarketKafkaProperties;
import cl.duoc.pedidos360_backend.messaging.event.PedidoEvento;
import cl.duoc.pedidos360_backend.messaging.producer.PedidoKafkaPublisher;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.LocalDateTime;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * El productor publica en el tópico de pedidos con key = pedidoId, y nunca
 * propaga un fallo de Kafka.
 */
class PedidoKafkaPublisherTest {

    private static final String TOPICO = "tecnomarket.pedidos.eventos";

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, PedidoEvento> kafkaTemplate = mock(KafkaTemplate.class);

    private final PedidoKafkaPublisher publisher = new PedidoKafkaPublisher(kafkaTemplate,
            new TecnomarketKafkaProperties(
                    new TecnomarketKafkaProperties.Topics(TOPICO, "tecnomarket.inventario.eventos"),
                    new TecnomarketKafkaProperties.ConsumerGroups("pedidos-estado"),
                    new TecnomarketKafkaProperties.Dlt(".DLT"),
                    new TecnomarketKafkaProperties.Reintentos(2, 1000)));

    private final PedidoEvento evento = new PedidoEvento("ev-1", PedidoEvento.Tipo.PEDIDO_CREADO, 15L, "Notebook",
            2, "user-sub", "PENDIENTE", null, LocalDateTime.now());

    @Test
    void publicaEnElTopicoDePedidosConElPedidoIdComoKey() {
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(new CompletableFuture<>());

        publisher.publicar(evento);

        verify(kafkaTemplate).send(TOPICO, "15", evento);
    }

    @Test
    void siKafkaNoConfirma_noLanzaExcepcion() {
        CompletableFuture<SendResult<String, PedidoEvento>> fallido = CompletableFuture
                .failedFuture(new RuntimeException("sin brokers"));
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(fallido);

        assertThatCode(() -> publisher.publicar(evento)).doesNotThrowAnyException();
    }

    @Test
    void siSendFallaDeInmediato_noLanzaExcepcion() {
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenThrow(new RuntimeException("Timeout esperando metadata (max.block.ms)"));

        assertThatCode(() -> publisher.publicar(evento)).doesNotThrowAnyException();
    }
}