package com.example.kafkaavrodemo.producer;

import com.example.kafkaavrodemo.avro.UserEvent;
import com.example.kafkaavrodemo.config.KafkaTopicConfig;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * Service responsable de l'envoi des UserEvent vers Kafka.
 *
 * Ce qui se passe concretement quand on appelle send() :
 *   1. Spring Kafka recupere le KafkaTemplate<String, UserEvent> configure
 *      dans KafkaProducerConfig.
 *   2. KafkaTemplate delegue au KafkaProducer sous-jacent, qui appelle
 *      KafkaAvroSerializer.serialize(topic, userEvent).
 *   3. KafkaAvroSerializer serialise l'objet en binaire Avro et, AVANT
 *      d'envoyer le message, verifie aupres de la Schema Registry si le
 *      schema de UserEvent est deja enregistre pour le "subject"
 *      (par convention "<topic>-value"). S'il ne l'est pas encore (ou si
 *      c'est une nouvelle version), il l'enregistre - a condition que la
 *      nouvelle version soit compatible avec la regle de compatibilite
 *      configuree (BACKWARD ici, voir docker-compose.yml).
 *   4. Le message (cle=userId, valeur=bytes Avro) est envoye de facon
 *      asynchrone au broker Kafka, sur le topic "user-events".
 */
@Service
public class UserEventProducer {

    private static final Log log = LogFactory.getLog(UserEventProducer.class);
    private final KafkaTemplate<String, UserEvent> kafkaTemplate;

    public UserEventProducer(KafkaTemplate<String, UserEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Envoie un UserEvent sur le topic "user-events".
     *
     * On utilise l'userId comme CLE du message Kafka : Kafka garantit que
     * tous les messages ayant la meme cle vont toujours dans la meme
     * partition, et que l'ORDRE est preserve au sein d'une partition.
     * Ainsi, tous les evenements concernant un meme utilisateur seront
     * toujours lus dans l'ordre d'envoi par un consumer donne.
     */
    public CompletableFuture<SendResult<String, UserEvent>> send(UserEvent event) {
        log.info("Envoi d'un UserEvent : eventId=" + event.getEventId() + 
                 ", userId=" + event.getUserId() + 
                 ", type=" + event.getEventType());

        CompletableFuture<SendResult<String, UserEvent>> future =
                kafkaTemplate.send(KafkaTopicConfig.USER_EVENTS_TOPIC, event.getUserId().toString(), event);

        future.whenComplete((result, exception) -> {
            if (exception != null) {
                log.error("Echec de l'envoi de l'evenement eventId=" + event.getEventId() + 
                         " : " + exception.getMessage(), exception);
            } else {
                RecordMetadata metadata = result.getRecordMetadata();
                log.info("Evenement envoye avec succes : topic=" + metadata.topic() + 
                         ", partition=" + metadata.partition() + 
                         ", offset=" + metadata.offset());
            }
        });

        return future;
    }
}
