package com.example.kafkaavrodemo.config;

import com.example.kafkaavrodemo.avro.UserEvent;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;

import java.util.HashMap;
import java.util.Map;

/**
 * Configuration du cote CONSUMER de l'application.
 *
 * Deux points cruciaux specifiques a Avro :
 *
 *   1. SPECIFIC_AVRO_READER_CONFIG = true
 *      Par defaut, KafkaAvroDeserializer desserialise en GenericRecord
 *      (une sorte de Map generique champ -> valeur, sans typage fort).
 *      En mettant cette propriete a "true", on demande au deserializer de
 *      retourner directement une instance de notre classe generee
 *      (UserEvent, qui implemente SpecificRecord) : on retrouve alors un
 *      objet Java fortement type avec userEvent.getEmail(), etc.
 *
 *   2. La Schema Registry est interrogee a CHAQUE lecture d'un schema
 *      encore inconnu du client (l'ID de schema est cache localement
 *      ensuite), afin de savoir comment interpreter les bytes Avro recus.
 *      Le consumer n'a donc pas besoin de connaitre le schema a l'avance :
 *      il le recupere dynamiquement.
 */
@EnableKafka
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.properties.schema.registry.url}")
    private String schemaRegistryUrl;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    @Bean
    public ConsumerFactory<String, UserEvent> userEventConsumerFactory() {
        Map<String, Object> props = new HashMap<>();

        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);

        // Deserializer de la cle : String (symetrique du producer)
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        // Deserializer de la valeur : Avro via Confluent
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);

        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);

        // Cf. javadoc de la classe : true => objets fortement types
        // (SpecificRecord genere), false => GenericRecord generique.
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);

        // "earliest" : quand un NOUVEAU groupe de consumer demarre (pas
        // d'offset connu pour ce group.id), il relit le topic depuis le
        // debut plutot que d'attendre les prochains messages ("latest").
        // Pratique en developpement pour rejouer facilement les messages.
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Desactive le commit automatique periodique des offsets ; on
        // laisse Spring Kafka gerer l'acquittement (voir ContainerProperties
        // ci-dessous, mode "RECORD" = un commit apres chaque message traite
        // avec succes).
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        return new DefaultKafkaConsumerFactory<>(props);
    }

    /**
     * La ContainerFactory est utilisee par Spring pour creer les
     * "conteneurs" qui font tourner les @KafkaListener en arriere-plan
     * (threads de polling, gestion des offsets, retries, etc.).
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, UserEvent> userEventKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, UserEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(userEventConsumerFactory());

        // Nombre de threads consumer en parallele pour ce listener.
        // Ne doit pas depasser le nombre de partitions du topic (ici 3).
        factory.setConcurrency(3);

        // AckMode.RECORD : Spring commit l'offset juste apres le traitement
        // reussi de CHAQUE message (plus sur mais un peu plus couteux que
        // BATCH). Bon choix par defaut pour un projet pedagogique.
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);

        return factory;
    }
}
