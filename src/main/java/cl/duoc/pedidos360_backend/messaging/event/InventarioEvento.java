package cl.duoc.pedidos360_backend.messaging.event;

import java.time.LocalDateTime;

/**
 * Evento que publica productos en Kafka (tópico de inventario) con el resultado
 * de procesar un
 * pedido. Es una copia del contrato definido en Tecnomarket-productos: si
 * cambian los campos
 * allá, hay que cambiarlos aquí.
 * <p>
 * Pedidos usa: pedidoId (qué pedido), tipo (confirmar o rechazar) y
 * detalle/motivo (por qué se
 * rechazó). El resto de los campos los usa mensajería para analítica.
 */
public record InventarioEvento(
        String eventoId,
        Tipo tipo,
        Long pedidoId,
        String producto,
        Integer cantidad,
        Integer stockRestante,
        String motivo,
        String detalle,
        LocalDateTime fecha) {

    public enum Tipo {
        STOCK_DESCONTADO,
        STOCK_RECHAZADO
    }
}