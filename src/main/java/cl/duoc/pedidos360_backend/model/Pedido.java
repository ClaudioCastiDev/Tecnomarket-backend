package cl.duoc.pedidos360_backend.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.LocalDateTime;

@Entity
@Table(name = "pedidos")
public class Pedido {

    public static final String ESTADO_PENDIENTE = "PENDIENTE";

    /** Productos descontó el stock (evento STOCK_DESCONTADO de Kafka). */
    public static final String ESTADO_CONFIRMADO = "CONFIRMADO";
    /** Productos no pudo descontar el stock (evento STOCK_RECHAZADO de Kafka). */
    public static final String ESTADO_RECHAZADO = "RECHAZADO";

    private static final int LARGO_MOTIVO = 255;

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 20)
    private String estado;

    @Column(nullable = false, length = 120)
    private String producto;

    @Column(nullable = false)
    private Integer cantidad;

    /** Claim "sub" del usuario de Cognito que creó el pedido. */
    @Column(name = "cliente_sub", nullable = false, length = 64)
    private String clienteSub;

    @Column(nullable = false)
    private LocalDateTime fecha;

    /**
     * Por qué se rechazó el pedido (null si no fue rechazado). Columna nueva y
     * opcional.
     */
    @Column(length = LARGO_MOTIVO)
    private String motivo;

    protected Pedido() {
        // requerido por JPA
    }

    public Pedido(String estado, String producto, Integer cantidad, String clienteSub, LocalDateTime fecha) {
        this.estado = estado;
        this.producto = producto;
        this.cantidad = cantidad;
        this.clienteSub = clienteSub;
        this.fecha = fecha;
    }

    public Long getId() {
        return id;
    }

    public String getEstado() {
        return estado;
    }

    public String getProducto() {
        return producto;
    }

    public Integer getCantidad() {
        return cantidad;
    }

    public String getClienteSub() {
        return clienteSub;
    }

    public LocalDateTime getFecha() {
        return fecha;
    }

    public String getMotivo() {
        return motivo;
    }

    /**
     * Solo un pedido PENDIENTE puede cambiar de estado con el resultado del
     * inventario.
     */
    public boolean isPendiente() {
        return ESTADO_PENDIENTE.equals(estado);
    }

    public void confirmar() {
        this.estado = ESTADO_CONFIRMADO;
        this.motivo = null;
    }

    public void rechazar(String motivo) {
        this.estado = ESTADO_RECHAZADO;
        this.motivo = motivo == null || motivo.length() <= LARGO_MOTIVO ? motivo : motivo.substring(0, LARGO_MOTIVO);
    }
}