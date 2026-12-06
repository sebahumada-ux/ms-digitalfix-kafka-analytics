package cl.duoc.digitalfix.kafka.analytics.config;

import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import cl.duoc.digitalfix.kafka.analytics.model.OrdenEvento;
import cl.duoc.digitalfix.kafka.analytics.model.MetricaEvento;
import java.util.Map;

/** DTO JSON normally; preserve original bytes when deserialization fails. */
public class EventoODltSerializer extends DelegatingByTypeSerializer {
    public EventoODltSerializer() {
        super(Map.of(byte[].class, new ByteArraySerializer(),
                OrdenEvento.class, new JsonSerializer<OrdenEvento>().noTypeInfo(),
                MetricaEvento.class, new JsonSerializer<MetricaEvento>().noTypeInfo()));
    }
}
