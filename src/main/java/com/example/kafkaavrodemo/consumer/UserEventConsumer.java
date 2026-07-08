package com.example.kafkaavrodemo.consumer;

import com.example.kafkaavrodemo.avro.UserEvent;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumer Kafka qui ecoute le topic "user-events".
 *
 * Le "containerFactory" pointe vers le bean defini dans
 * KafkaConsumerConfig, qui sait deserialiser les messages Avro en objets
 * UserEvent fortement types (grace a SPECIFIC_AVRO_READER_CONFIG=true).
 *
 * Ce qui se passe a la reception d'un message :
 *   1. KafkaAvroDeserializer lit les 5 premiers octets du message
 *      (magic byte + ID de schema), interroge (ou utilise son cache
 *      local pour) la Schema Registry afin de recuperer le SCHEMA EXACT
 *      utilise par le producer au moment de l'ecriture.
 *   2. Si ce schema differe du schema "courant" connu du consumer (par ex.
 *      le consumer tourne encore avec le schema v1 alors qu'un producer a
 *      deja ete mis a jour en v2), Avro applique les regles de RESOLUTION
 *      DE SCHEMA : le champ manquant (phoneNumber) est simplement ignore
 *      cote consumer v1, ou rempli avec sa valeur par defaut si c'est le
 *      consumer qui est en v2 et lit un message ecrit en v1.
 *      => C'est exactement ce qui permet de deployer producers et
 *      consumers de facon independante, sans "big bang" de deploiement.
 */
@Component
public class UserEventConsumer {

    private static final Log log = LogFactory.getLog(UserEventConsumer.class);

    @KafkaListener(
            topics = "user-events",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "userEventKafkaListenerContainerFactory")
    public void consume(ConsumerRecord<String, UserEvent> record) {
        UserEvent event = record.value();

        String message = "Evenement recu :\n" +
                "  topic     = " + record.topic() + "\n" +
                "  partition = " + record.partition() + "\n" +
                "  offset    = " + record.offset() + "\n" +
                "  cle       = " + record.key() + "\n" +
                "  eventId   = " + event.getEventId() + "\n" +
                "  userId    = " + event.getUserId() + "\n" +
                "  eventType = " + event.getEventType() + "\n" +
                "  email     = " + event.getEmail() + "\n" +
                "  telephone = " + event.getPhoneNumber() + "\n" +
                "  timestamp = " + event.getTimestamp();
        
        log.info(message);
    }
}
