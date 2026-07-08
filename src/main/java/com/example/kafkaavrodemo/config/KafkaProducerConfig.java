package com.example.kafkaavrodemo.config;

import com.example.kafkaavrodemo.avro.UserEvent;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Configuration du cote PRODUCER de l'application.
 *
 * L'idee centrale d'Avro + Kafka cote producer :
 *   1. On serialise la CLE en String (StringSerializer) : ici la cle sera
 *      l'userId, ce qui garantit que tous les evenements d'un meme
 *      utilisateur atterrissent toujours sur la MEME PARTITION (donc dans
 *      le meme ordre de production => tres important pour la coherence).
 *   2. On serialise la VALEUR avec KafkaAvroSerializer (fourni par
 *      Confluent). Ce serializer :
 *        a. Convertit l'objet Java (UserEvent, genere par avro-maven-plugin)
 *           en binaire Avro compact.
 *        b. Contacte la Schema Registry (schema.registry.url) pour
 *           enregistrer le schema associe s'il n'existe pas deja, ou
 *           recuperer son ID s'il existe deja.
 *        c. Prefixe le message binaire avec un "magic byte" + l'ID du
 *           schema (5 octets), afin que le consumer sache quel schema
 *           utiliser pour decoder, SANS avoir a embarquer le schema en
 *           entier dans chaque message (c'est tout l'interet d'Avro par
 *           rapport a un JSON qui repeterait les noms de champs partout).
 */
@Configuration
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.properties.schema.registry.url}")
    private String schemaRegistryUrl;

    @Bean
    public ProducerFactory<String, UserEvent> userEventProducerFactory() {
        Map<String, Object> configProps = new HashMap<>();

        // Adresse(s) du/des broker(s) Kafka
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // Serializer de la cle : simple chaine de caracteres (userId)
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // Serializer de la valeur : Avro via Confluent, qui gere lui-meme
        // le dialogue avec la Schema Registry
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);

        // URL de la Schema Registry : propriete specifique au serializer
        // Confluent (pas une propriete Kafka standard)
        configProps.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);

        // acks=all : le broker leader attend la confirmation de toutes les
        // replicas in-sync avant d'accuser reception. Le plus sur, au prix
        // d'un peu de latence.
        configProps.put(ProducerConfig.ACKS_CONFIG, "all");

        // Evite les doublons en cas de retry automatique du producer
        // (necessite acks=all, ce qui est deja le cas ci-dessus)
        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        // Nombre de tentatives en cas d'erreur transitoire
        configProps.put(ProducerConfig.RETRIES_CONFIG, 3);

        return new DefaultKafkaProducerFactory<>(configProps);
    }

    /**
     * KafkaTemplate est l'equivalent, cote Spring, du KafkaProducer "brut".
     * Il encapsule le ProducerFactory et expose des methodes pratiques
     * (send(...)) retournant un CompletableFuture pour suivre le resultat
     * de l'envoi de facon asynchrone.
     */
    @Bean
    public KafkaTemplate<String, UserEvent> userEventKafkaTemplate() {
        return new KafkaTemplate<>(userEventProducerFactory());
    }
}
