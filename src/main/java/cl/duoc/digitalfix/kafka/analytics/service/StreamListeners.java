package cl.duoc.digitalfix.kafka.analytics.service;

import cl.duoc.digitalfix.kafka.analytics.model.MetricaEvento;
import cl.duoc.digitalfix.kafka.analytics.model.OrdenEvento;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Component
public class StreamListeners {
    private static final Logger log = LoggerFactory.getLogger(StreamListeners.class);
    private final KafkaTemplate<String,Object> kafka;
    private final ResumenService resumen;
    private final String destino;

    public StreamListeners(KafkaTemplate<String,Object> kafka, ResumenService resumen,
                           @Value("${app.kafka.topics.analytics}") String destino) {
        this.kafka = kafka; this.resumen = resumen; this.destino = destino;
    }

    @KafkaListener(topics = "${app.kafka.topics.workorders}", groupId = "${app.kafka.groups.workorders}")
    public void escucharOrden(ConsumerRecord<String,OrdenEvento> record) throws Exception {
        OrdenEvento origen = record.value();
        String categoria = ClasificadorOrden.clasificar(origen);
        MetricaEvento metrica = new MetricaEvento(UUID.randomUUID().toString(), origen.eventId(),
                origen.workOrderId(), origen.estado(), categoria, Instant.now().toString());
        // Esperar ACK del broker antes de confirmar el offset de la orden consumida.
        var resultado = kafka.send(destino, String.valueOf(origen.workOrderId()),
                        metrica)
                .get(15, TimeUnit.SECONDS);
        log.info("Orden procesada: orden={}, estado={}, partition={}, offset={}, metricaPartition={}",
                origen.workOrderId(), origen.estado(), record.partition(), record.offset(),
                resultado.getRecordMetadata().partition());
    }

    @KafkaListener(topics = "${app.kafka.topics.analytics}", groupId = "${app.kafka.groups.analytics}")
    public void escucharMetrica(ConsumerRecord<String,MetricaEvento> record) throws Exception {
        MetricaEvento metrica = record.value();
        resumen.registrar(metrica);
        log.info("METRICA procesada: orden={}, categoria={}, partition={}, offset={}",
                metrica.workOrderId(), metrica.categoria(), record.partition(), record.offset());
    }
}
