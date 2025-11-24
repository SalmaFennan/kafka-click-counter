package ma.enset.clickconsumerapi.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
@Slf4j
public class ClickConsumerService {

    private final Map<String, Long> clickCounts = new ConcurrentHashMap<>();
    private long totalClicks = 0;

    @KafkaListener(topics = "${kafka.topic.click-counts}", groupId = "${spring.kafka.consumer.group-id}")
    public void consumeClickCounts(String message, org.apache.kafka.clients.consumer.ConsumerRecord<String, String> record) {
        try {
            String key = record.key();
            long count = Long.parseLong(message);

            if ("TOTAL".equals(key)) {
                totalClicks = count;
                log.info("📊 Total global: {}", totalClicks);
            } else {
                clickCounts.put(key, count);
                log.info("📈 User: {}, Count: {}", key, count);
            }
        } catch (NumberFormatException e) {
            log.error("Erreur parsing: {}", message, e);
        }
    }

    public long getTotalClicks() {
        return totalClicks;
    }

    public Map<String, Long> getClickCountsByUser() {
        return new ConcurrentHashMap<>(clickCounts);
    }

    public long getClickCountForUser(String userId) {
        return clickCounts.getOrDefault(userId, 0L);
    }
}