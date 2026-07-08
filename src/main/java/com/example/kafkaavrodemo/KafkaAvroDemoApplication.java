package com.example.kafkaavrodemo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Point d'entree de l'application Spring Boot.
 *
 * Rappel de l'architecture globale du projet :
 *
 *   [Controller REST] --> [UserEventProducer] --(Avro binaire)--> [Topic Kafka "user-events"]
 *                                                                          |
 *                                                                          v
 *                                                          [UserEventConsumer] (@KafkaListener)
 *
 *   A chaque envoi/reception, le serializer/deserializer Avro dialogue avec
 *   la Schema Registry (http://localhost:8081) pour :
 *     - enregistrer le schema s'il n'existe pas encore (producer),
 *     - recuperer le schema correspondant a l'ID encode dans le message
 *       (consumer), afin de savoir comment decoder les bytes recus.
 */
@SpringBootApplication
public class KafkaAvroDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaAvroDemoApplication.class, args);
    }
}
