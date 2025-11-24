package ma.enset.clickstreamprocessor.service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.Properties;

@Service
@Slf4j
public class ClickStreamProcessor {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.streams.application-id}")
    private String applicationId;

    @Value("${kafka.topic.clicks}")
    private String clicksTopic;

    @Value("${kafka.topic.click-counts}")
    private String clickCountsTopic;

    private KafkaStreams kafkaStreams;

    @PostConstruct
    public void startStreaming() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> clicksStream = builder.stream(clicksTopic);

        // Comptage par utilisateur
        KTable<String, Long> clickCountsByUser = clicksStream
                .groupByKey()
                .count(Materialized.as("clicks-count-store"));

        clickCountsByUser
                .toStream()
                .mapValues((userId, count) -> String.valueOf(count))
                .peek((userId, count) ->
                        log.info("📊 User: {}, Clics: {}", userId, count))
                .to(clickCountsTopic, Produced.with(Serdes.String(), Serdes.String()));

        // Total global
        KTable<String, Long> totalClicks = clicksStream
                .groupBy((key, value) -> "TOTAL", Grouped.with(Serdes.String(), Serdes.String()))
                .count(Materialized.as("total-clicks-store"));

        totalClicks
                .toStream()
                .mapValues((key, count) -> String.valueOf(count))
                .peek((key, count) ->
                        log.info("🌍 Total: {}", count))
                .to(clickCountsTopic, Produced.with(Serdes.String(), Serdes.String()));

        kafkaStreams = new KafkaStreams(builder.build(), props);
        kafkaStreams.start();

        log.info("✅ Kafka Streams démarré !");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("🛑 Arrêt de Kafka Streams...");
            kafkaStreams.close();
        }));
    }

    @PreDestroy
    public void stopStreaming() {
        if (kafkaStreams != null) {
            kafkaStreams.close();
        }
    }
}