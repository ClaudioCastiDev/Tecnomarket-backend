package cl.duoc.pedidos360_backend.messaging.event;

import cl.duoc.pedidos360_backend.model.Pedido;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * Evento del ciclo de vida de un pedido que este servicio publica en Kafka
 * (tópico de pedidos).
 * Viaja como JSON con key = pedidoId, así todos los eventos de un pedido quedan
 * en la misma
 * partición y en orden (creado -> confirmado / rechazado).
 * <p>
 * Por qué cada campo:
 * <ul>
 * <li>eventoId: identificador único, para que los consumidores detecten
 * duplicados.</li>
 * <li>tipo: qué le pasó al pedido.</li>
 * <li>pedidoId, producto, cantidad, clienteSub: de qué pedido se trata y de
 * quién es.</li>
 * <li>estado y motivo: estado del pedido después del evento y, si se rechazó,
 * por qué.</li>
 * <li>fecha: cuándo ocurrió.</li>
 * </ul>
 * Consumidor: mensajería (analítica de ventas en tiempo real).
 */
public record PedidoEvento(
        String eventoId,
        Tipo tipo,
        Long pedidoId,
        String producto,
        Integer cantidad,
        String clienteSub,
        String estado,
        String motivo,
        LocalDateTime fecha) {

    public enum Tipo {
        PEDIDO_CREADO,
        PEDIDO_CONFIRMADO,
        PEDIDO_RECHAZADO
    }

    public static PedidoEvento de(Tipo tipo, Pedido p) {
        return new PedidoEvento(UUID.randomUUID().toString(), tipo, p.getId(), p.getProducto(), p.getCantidad(),
                p.getClienteSub(), p.getEstado(), p.getMotivo(), LocalDateTime.now());
    }
}