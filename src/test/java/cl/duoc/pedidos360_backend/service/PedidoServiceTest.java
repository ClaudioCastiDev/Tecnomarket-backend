package cl.duoc.pedidos360_backend.service;

import cl.duoc.pedidos360_backend.dto.PedidoRequest;
import cl.duoc.pedidos360_backend.messaging.event.InventarioEvento;
import cl.duoc.pedidos360_backend.messaging.event.PedidoCreadoEvent;
import cl.duoc.pedidos360_backend.messaging.event.PedidoEvento;
import cl.duoc.pedidos360_backend.messaging.producer.PedidoEventPublisher;
import cl.duoc.pedidos360_backend.messaging.producer.PedidoKafkaPublisher;
import cl.duoc.pedidos360_backend.model.Pedido;
import cl.duoc.pedidos360_backend.repository.PedidoRepository;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import java.time.LocalDateTime;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Prueba la lógica de negocio aislada de la base de datos, RabbitMQ y Kafka.
 */
class PedidoServiceTest {

    private final PedidoRepository repository = mock(PedidoRepository.class);
    private final PedidoEventPublisher publisher = mock(PedidoEventPublisher.class);
    private final PedidoKafkaPublisher kafkaPublisher = mock(PedidoKafkaPublisher.class);
    private final PedidoService service = new PedidoService(repository, publisher, kafkaPublisher);

    @Test
    void creaPedidoPendiente_loGuarda_yLuegoPublicaElEvento() {
        when(repository.save(any(Pedido.class))).thenAnswer(inv -> inv.getArgument(0));

        Pedido creado = service.crear(new PedidoRequest("Notebook", 2), "user-sub");

        assertThat(creado.getEstado()).isEqualTo(Pedido.ESTADO_PENDIENTE);
        assertThat(creado.getClienteSub()).isEqualTo("user-sub");

        // Primero se guarda y después se publica (nunca se avisa de un pedido no
        // guardado).
        InOrder orden = inOrder(repository, publisher, kafkaPublisher);
        orden.verify(repository).save(any(Pedido.class));
        ArgumentCaptor<PedidoCreadoEvent> evento = ArgumentCaptor.forClass(PedidoCreadoEvent.class);
        orden.verify(publisher).publicarPedidoCreado(evento.capture());
        ArgumentCaptor<PedidoEvento> eventoKafka = ArgumentCaptor.forClass(PedidoEvento.class);
        orden.verify(kafkaPublisher).publicar(eventoKafka.capture());

        assertThat(evento.getValue().producto()).isEqualTo("Notebook");
        assertThat(evento.getValue().cantidad()).isEqualTo(2);
        assertThat(evento.getValue().clienteSub()).isEqualTo("user-sub");
        assertThat(eventoKafka.getValue().tipo()).isEqualTo(PedidoEvento.Tipo.PEDIDO_CREADO);
        assertThat(eventoKafka.getValue().estado()).isEqualTo(Pedido.ESTADO_PENDIENTE);
    }

    // ------------------------------------------- Resultado del inventario (Kafka)

    private static Pedido pendiente() {
        return new Pedido(Pedido.ESTADO_PENDIENTE, "Notebook", 2, "user-sub", LocalDateTime.now());
    }

    private static InventarioEvento resultado(InventarioEvento.Tipo tipo, String motivo, String detalle) {
        return new InventarioEvento("ev-1", tipo, 7L, "Notebook", 2,
                tipo == InventarioEvento.Tipo.STOCK_DESCONTADO ? 8 : null,
                motivo, detalle, LocalDateTime.now());
    }

    @Test
    void stockDescontado_confirmaElPedidoYPublicaPedidoConfirmado() {
        Pedido pedido = pendiente();
        when(repository.findById(7L)).thenReturn(Optional.of(pedido));
        when(repository.save(any(Pedido.class))).thenAnswer(inv -> inv.getArgument(0));

        var r = service.aplicarResultadoInventario(resultado(InventarioEvento.Tipo.STOCK_DESCONTADO, null, null));

        assertThat(r).isEqualTo(PedidoService.ResultadoInventario.CONFIRMADO);
        assertThat(pedido.getEstado()).isEqualTo(Pedido.ESTADO_CONFIRMADO);
        assertThat(pedido.getMotivo()).isNull();
        ArgumentCaptor<PedidoEvento> evento = ArgumentCaptor.forClass(PedidoEvento.class);
        verify(kafkaPublisher).publicar(evento.capture());
        assertThat(evento.getValue().tipo()).isEqualTo(PedidoEvento.Tipo.PEDIDO_CONFIRMADO);
    }

    @Test
    void stockRechazado_rechazaElPedidoConElDetalleComoMotivo() {
        Pedido pedido = pendiente();
        when(repository.findById(7L)).thenReturn(Optional.of(pedido));
        when(repository.save(any(Pedido.class))).thenAnswer(inv -> inv.getArgument(0));

        var r = service.aplicarResultadoInventario(resultado(InventarioEvento.Tipo.STOCK_RECHAZADO,
                "STOCK_INSUFICIENTE", "Stock insuficiente de 'Notebook': se piden 2 y hay 1"));

        assertThat(r).isEqualTo(PedidoService.ResultadoInventario.RECHAZADO);
        assertThat(pedido.getEstado()).isEqualTo(Pedido.ESTADO_RECHAZADO);
        assertThat(pedido.getMotivo()).contains("Stock insuficiente");
        ArgumentCaptor<PedidoEvento> evento = ArgumentCaptor.forClass(PedidoEvento.class);
        verify(kafkaPublisher).publicar(evento.capture());
        assertThat(evento.getValue().tipo()).isEqualTo(PedidoEvento.Tipo.PEDIDO_RECHAZADO);
        assertThat(evento.getValue().motivo()).contains("Stock insuficiente");
    }

    @Test
    void eventoDuplicado_noCambiaUnPedidoYaProcesado() {
        Pedido pedido = pendiente();
        pedido.confirmar();
        when(repository.findById(7L)).thenReturn(Optional.of(pedido));

        var r = service.aplicarResultadoInventario(resultado(InventarioEvento.Tipo.STOCK_RECHAZADO,
                "STOCK_INSUFICIENTE", "llegó tarde"));

        assertThat(r).isEqualTo(PedidoService.ResultadoInventario.YA_PROCESADO);
        assertThat(pedido.getEstado()).isEqualTo(Pedido.ESTADO_CONFIRMADO);
        verify(repository, never()).save(any());
        verify(kafkaPublisher, never()).publicar(any());
    }

    @Test
    void pedidoInexistente_noHaceNada() {
        when(repository.findById(7L)).thenReturn(Optional.empty());

        var r = service.aplicarResultadoInventario(resultado(InventarioEvento.Tipo.STOCK_DESCONTADO, null, null));

        assertThat(r).isEqualTo(PedidoService.ResultadoInventario.PEDIDO_INEXISTENTE);
        verify(repository, never()).save(any());
        verify(kafkaPublisher, never()).publicar(any());
    }
}