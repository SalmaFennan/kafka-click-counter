package ma.enset.clickconsumerapi.controller;

import lombok.RequiredArgsConstructor;
import ma.enset.clickconsumerapi.service.ClickConsumerService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/clicks")
@RequiredArgsConstructor
@CrossOrigin(origins = "*")
public class ClickCountController {

    private final ClickConsumerService clickConsumerService;

    @GetMapping("/count")
    public ResponseEntity<Map<String, Object>> getTotalClickCount() {
        Map<String, Object> response = new HashMap<>();
        response.put("totalClicks", clickConsumerService.getTotalClicks());
        response.put("timestamp", System.currentTimeMillis());
        return ResponseEntity.ok(response);
    }

    @GetMapping("/count/user/{userId}")
    public ResponseEntity<Map<String, Object>> getClickCountByUser(@PathVariable String userId) {
        Map<String, Object> response = new HashMap<>();
        response.put("userId", userId);
        response.put("clicks", clickConsumerService.getClickCountForUser(userId));
        response.put("timestamp", System.currentTimeMillis());
        return ResponseEntity.ok(response);
    }

    @GetMapping("/count/all")
    public ResponseEntity<Map<String, Object>> getAllClickCounts() {
        Map<String, Object> response = new HashMap<>();
        response.put("totalClicks", clickConsumerService.getTotalClicks());
        response.put("clicksByUser", clickConsumerService.getClickCountsByUser());
        response.put("timestamp", System.currentTimeMillis());
        return ResponseEntity.ok(response);
    }
}