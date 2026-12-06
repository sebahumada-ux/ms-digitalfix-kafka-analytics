package cl.duoc.digitalfix.kafka.analytics.config;

import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.type.TypeFactory;
import org.apache.kafka.common.header.Headers;
import cl.duoc.digitalfix.kafka.analytics.model.OrdenEvento;
import cl.duoc.digitalfix.kafka.analytics.model.MetricaEvento;

public final class TipoEvento {
    private TipoEvento() {}
    public static JavaType resolver(String topic, byte[] data, Headers headers) {
        Class<?> tipo = switch (topic) {
            case "digitalfix.ordenes.eventos" -> OrdenEvento.class;
            case "digitalfix.analitica.eventos" -> MetricaEvento.class;
            default -> throw new IllegalArgumentException("Tópico no reconocido: " + topic);
        };
        return TypeFactory.defaultInstance().constructType(tipo);
    }
}
