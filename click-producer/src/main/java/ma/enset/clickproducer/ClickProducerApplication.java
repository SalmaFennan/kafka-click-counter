package ma.enset.clickproducer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class ClickProducerApplication {

    public static void main(String[] args) {
        SpringApplication.run(ClickProducerApplication.class, args);
        System.out.println("===========================================");
        System.out.println("🚀 Click Producer démarré sur http://localhost:8081");
        System.out.println("===========================================");
    }
}