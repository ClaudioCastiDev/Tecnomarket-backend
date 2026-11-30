package cl.duoc.pedidos360_backend.messaging;

import cl.duoc.pedidos360_backend.messaging.consumer.EventoInvalidoException;
import cl.duoc.pedidos360_backend.messaging.consumer.InventarioEventListener;
import cl.duoc.pedidos360_backend.messaging.event.InventarioEvento;
import cl.duoc.pedidos360_backend.service.PedidoService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Prueba el consumidor Kafka sin un broker real: se le entrega un
 * ConsumerRecord armado a mano
 * y el servicio es un mock. Un evento inválido debe lanzar
 * EventoInvalidoException (el error
 * handler lo envía al DLT sin reintentar) y no llegar al servicio.
 */
class InventarioEventListenerTest {

    private static final String TOPICO = "tecnomarket.inventario.eventos";
    private static final String JSON_DESCONTADO = """
            {"eventoId":"ev-1","tipo":"STOCK_DESCONTADO","pedidoId":7,"producto":"Notebook","cantidad":2,
             "stockRestante":8,"motivo":null,"detalle":null,"fecha":"2026-11-29T18:20:00"}""";

    private final PedidoService pedidoService = mock(PedidoService.class);
    private final InventarioEventListener listener = new InventarioEventListener(pedidoService,
            JsonMapper.builder().build());

    private static ConsumerRecord<String, String> registro(String json) {
        return new ConsumerRecord<>(TOPICO, 1, 42L, "notebook", json);
    }

    @Test
    void eventoValido_seEntregaAlServicioConSusDatos() {
        when(pedidoService.aplicarResultadoInventario(any()))
                .thenReturn(PedidoService.ResultadoInventario.CONFIRMADO);

        listener.onInventario(registro(JSON_DESCONTADO));

        ArgumentCaptor<InventarioEvento> evento = ArgumentCaptor.forClass(InventarioEvento.class);
        verify(pedidoService).aplicarResultadoInventario(evento.capture());
        assertThat(evento.getValue().pedidoId()).isEqualTo(7L);
        assertThat(evento.getValue().tipo()).isEqualTo(InventarioEvento.Tipo.STOCK_DESCONTADO);
        assertThat(evento.getValue().stockRestante()).isEqualTo(8);
    }

    @Test
    void jsonMalformado_esEventoInvalidoYNoLlegaAlServicio() {
        assertThatThrownBy(() -> listener.onInventario(registro("esto no es json")))
                .isInstanceOf(EventoInvalidoException.class);
        verify(pedidoService, never()).aplicarResultadoInventario(any());
    }

    @Test
    void eventoSinPedidoId_esEventoInvalido() {
        assertThatThrownBy(() -> listener.onInventario(registro(JSON_DESCONTADO.replace("\"pedidoId\":7,", ""))))
                .isInstanceOf(EventoInvalidoException.class)
                .hasMessageContaining("pedidoId");
        verify(pedidoService, never()).aplicarResultadoInventario(any());
    }

    @Test
    void tipoDesconocido_esEventoInvalido() {
        assertThatThrownBy(() -> listener.onInventario(registro(JSON_DESCONTADO.replace("STOCK_DESCONTADO", "OTRO"))))
                .isInstanceOf(EventoInvalidoException.class);
    }

    @Test
    void mensajeVacio_esEventoInvalido() {
        assertThatThrownBy(() -> listener.onInventario(registro("")))
                .isInstanceOf(EventoInvalidoException.class);
    }

    @Test
    void errorTecnicoDelServicio_sePropagaParaQueSeReintente() {
        when(pedidoService.aplicarResultadoInventario(any())).thenThrow(new IllegalStateException("BD caída"));

        assertThatThrownBy(() -> listener.onInventario(registro(JSON_DESCONTADO)))
                .isInstanceOf(IllegalStateException.class);
    }
}