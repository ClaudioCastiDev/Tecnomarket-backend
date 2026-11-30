package cl.duoc.pedidos360_backend.service;

import cl.duoc.pedidos360_backend.dto.PedidoRequest;
import cl.duoc.pedidos360_backend.messaging.event.InventarioEvento;
import cl.duoc.pedidos360_backend.messaging.event.PedidoCreadoEvent;
import cl.duoc.pedidos360_backend.messaging.event.PedidoEvento;
import cl.duoc.pedidos360_backend.messaging.producer.PedidoEventPublisher;
import cl.duoc.pedidos360_backend.messaging.producer.PedidoKafkaPublisher;
import cl.duoc.pedidos360_backend.model.Pedido;
import cl.duoc.pedidos360_backend.repository.PedidoRepository;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Optional;

/**
 * Lógica de negocio de pedidos. Separa responsabilidades:
 * <ul>
 * <li>el controlador solo atiende HTTP,</li>
 * <li>este servicio decide qué es un pedido nuevo, lo guarda y decide su
 * estado,</li>
 * <li>los publicadores ({@link PedidoEventPublisher} para RabbitMQ y
 * {@link PedidoKafkaPublisher} para Kafka) son los únicos que hablan con los
 * brokers.</li>
 * </ul>
 * El evento se publica DESPUÉS de guardar, para que lleve el id real del
 * pedido y nunca se avise de un pedido que no quedó en la base de datos.
 */
@Service
public class PedidoService {

    /**
     * Qué pasó al aplicar un resultado del inventario (se registra en el log del
     * listener).
     */
    public enum ResultadoInventario {
        /** El pedido pasó de PENDIENTE a CONFIRMADO. */
        CONFIRMADO,
        /** El pedido pasó de PENDIENTE a RECHAZADO. */
        RECHAZADO,
        /**
         * El pedido ya no estaba PENDIENTE (evento duplicado o tardío): no se cambia
         * nada.
         */
        YA_PROCESADO,
        /**
         * El pedido no existe (por ejemplo, se eliminó): no hay nada que actualizar.
         */
        PEDIDO_INEXISTENTE
    }

    private final PedidoRepository repository;
    private final PedidoEventPublisher publisher;
    private final PedidoKafkaPublisher kafkaPublisher;

    public PedidoService(PedidoRepository repository, PedidoEventPublisher publisher,
            PedidoKafkaPublisher kafkaPublisher) {
        this.repository = repository;
        this.publisher = publisher;
        this.kafkaPublisher = kafkaPublisher;
    }

    public Pedido crear(PedidoRequest request, String clienteSub) {
        Pedido pedido = new Pedido(Pedido.ESTADO_PENDIENTE, request.producto(), request.cantidad(),
                clienteSub, LocalDateTime.now());
        Pedido guardado = repository.save(pedido);
        publisher.publicarPedidoCreado(PedidoCreadoEvent.from(guardado));
        kafkaPublisher.publicar(PedidoEvento.de(PedidoEvento.Tipo.PEDIDO_CREADO, guardado));
        return guardado;
    }

    /**
     * Aplica el resultado del descuento de stock (evento de Kafka publicado por
     * productos).
     * <p>
     * Es IDEMPOTENTE: solo un pedido PENDIENTE cambia de estado. Kafka y productos
     * garantizan
     * entrega "al menos una vez", así que el mismo resultado puede llegar dos
     * veces; la segunda
     * vez el pedido ya no está PENDIENTE y no se hace nada (tampoco se vuelve a
     * publicar).
     * <p>
     * Si el pedido cambia de estado, se publica PEDIDO_CONFIRMADO o
     * PEDIDO_RECHAZADO en el
     * tópico de pedidos, después de guardar.
     */
    public ResultadoInventario aplicarResultadoInventario(InventarioEvento evento) {
        Optional<Pedido> encontrado = repository.findById(evento.pedidoId());
        if (encontrado.isEmpty()) {
            return ResultadoInventario.PEDIDO_INEXISTENTE;
        }
        Pedido pedido = encontrado.get();
        if (!pedido.isPendiente()) {
            return ResultadoInventario.YA_PROCESADO;
        }

        boolean descontado = evento.tipo() == InventarioEvento.Tipo.STOCK_DESCONTADO;
        if (descontado) {
            pedido.confirmar();
        } else {
            pedido.rechazar(evento.detalle() != null ? evento.detalle() : evento.motivo());
        }
        Pedido guardado = repository.save(pedido);

        kafkaPublisher.publicar(PedidoEvento.de(
                descontado ? PedidoEvento.Tipo.PEDIDO_CONFIRMADO : PedidoEvento.Tipo.PEDIDO_RECHAZADO, guardado));
        return descontado ? ResultadoInventario.CONFIRMADO : ResultadoInventario.RECHAZADO;
    }
}