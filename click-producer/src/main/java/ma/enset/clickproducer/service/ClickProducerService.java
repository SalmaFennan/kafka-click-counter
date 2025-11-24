package ma.enset.clickproducer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class ClickProducerService {

    private final KafkaTemplate<String, String> kafkaTemplate;

    @Value("${kafka.topic.clicks}")
    private String clicksTopic;

    public void sendClick(String userId) {
        try {
            // Créer une variable final pour l'utiliser dans la lambda
            final String finalUserId;
            if (userId == null || userId.isEmpty()) {
                finalUserId = "user-" + UUID.randomUUID().toString().substring(0, 8);
            } else {
                finalUserId = userId;
            }

            String message = "click";

            kafkaTemplate.send(clicksTopic, finalUserId, message)
                    .whenComplete((result, ex) -> {
                        if (ex == null) {
                            log.info("Click envoyé - UserId: {}, Partition: {}, Offset: {}",
                                    finalUserId,
                                    result.getRecordMetadata().partition(),
                                    result.getRecordMetadata().offset());
                        } else {
                            log.error("Erreur lors de l'envoi du click - UserId: {}", finalUserId, ex);
                        }
                    });
        } catch (Exception e) {
            log.error("Erreur lors de l'envoi du message Kafka", e);
            throw new RuntimeException("Erreur lors de l'envoi du click", e);
        }
    }
}