package cl.duoc.digitalfix.kafka.analytics;

import cl.duoc.digitalfix.kafka.analytics.config.EventoODltSerializer;
import cl.duoc.digitalfix.kafka.analytics.config.TipoEvento;
import cl.duoc.digitalfix.kafka.analytics.model.OrdenEvento;
import cl.duoc.digitalfix.kafka.analytics.model.MetricaEvento;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import java.nio.charset.StandardCharsets;
import static org.junit.jupiter.api.Assertions.*;

class SerializacionEftTest {
    @Test void conservaBytesInvalidosEnDlt() {
        byte[] invalidos = "{esto no es json}".getBytes(StandardCharsets.UTF_8);
        try (var serializer = new EventoODltSerializer()) {
            assertArrayEquals(invalidos, serializer.serialize("digitalfix.ordenes.eventos.DLT", invalidos));
        }
    }
    @Test void serializaDtoSinDobleCodificacion() throws Exception {
        var evento = new OrdenEvento("e1", 182L, 25L, "ASIGNADA", 3L, "2026-12-05T18:00:00Z");
        try (var serializer = new EventoODltSerializer()) {
            var bytes = serializer.serialize("digitalfix.ordenes.eventos", new RecordHeaders(), evento);
            assertEquals(evento, new ObjectMapper().readValue(bytes, OrdenEvento.class));
        }
    }
    @Test void eligeTipoSegunTopico() {
        assertEquals(OrdenEvento.class, TipoEvento.resolver("digitalfix.ordenes.eventos", null, new RecordHeaders()).getRawClass());
        assertEquals(MetricaEvento.class, TipoEvento.resolver("digitalfix.analitica.eventos", null, new RecordHeaders()).getRawClass());
    }
}
