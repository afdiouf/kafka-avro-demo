package com.example.kafkaavrodemo.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declare le(s) topic(s) Kafka utilises par l'application.
 *
 * Spring Kafka detecte automatiquement les beans de type NewTopic au
 * demarrage et cree les topics correspondants s'ils n'existent pas deja
 * (via l'admin client Kafka). C'est tres pratique en developpement, mais
 * en production on prefere souvent gerer la creation des topics de facon
 * explicite et versionnee (Terraform, scripts dedies, etc.) plutot que de
 * laisser l'application le faire implicitement.
 */
@Configuration
public class KafkaTopicConfig {

    public static final String USER_EVENTS_TOPIC = "user-events";

    @Bean
    public NewTopic userEventsTopic() {
        return TopicBuilder.name(USER_EVENTS_TOPIC)
                // 3 partitions : permet de paralleliser la consommation
                // (jusqu'a 3 consumers actifs simultanement dans un meme
                // groupe de consommateurs).
                .partitions(3)
                // replication factor = 1 car on a un seul broker Kafka dans
                // ce docker-compose local. En production, on met
                // typiquement 3 pour tolerer la perte d'un broker.
                .replicas(1)
                .build();
    }
}
