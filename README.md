# Kafka + Avro avec Spring Boot — Projet pédagogique

Projet complet et commenté pour apprendre à utiliser **Apache Avro** comme format de sérialisation avec **Kafka**, dans une application **Spring Boot**. Tout le code est fonctionnel et abondamment commenté ; ce README explique les concepts, la mise en route et des pistes pour aller plus loin.

## 1. Pourquoi Avro (et pas juste du JSON) ?

Avec Kafka, on pourrait très bien envoyer des messages en JSON brut. Avro apporte trois choses que JSON n'offre pas nativement :

1. **Un schéma explicite et versionné.** Chaque message Avro est associé à un schéma (fichier `.avsc`) qui décrit précisément la structure des données (types, champs obligatoires/optionnels, valeurs par défaut). Ce schéma est stocké et versionné dans un service central : la **Schema Registry**.
2. **Un format binaire compact.** Contrairement au JSON qui répète les noms de champs dans chaque message, Avro n'envoie que les valeurs (le schéma étant déjà connu séparément). Les messages sont donc beaucoup plus légers.
3. **Une gestion fine de la compatibilité des schémas.** La Schema Registry peut refuser l'enregistrement d'un nouveau schéma s'il n'est pas compatible avec les règles définies (voir section 4), ce qui évite qu'un producer et un consumer se "cassent" mutuellement lors d'une évolution du contrat de données.

## 2. Comment un message Avro circule dans Kafka

```
┌──────────────┐        ┌────────────────────┐        ┌──────────────┐
│   Producer   │        │   Schema Registry   │        │   Consumer   │
│ (UserEvent   │──(1)──▶│  enregistre/valide   │        │  (UserEvent  │
│  Java object)│        │   le schéma Avro     │        │   Java object)│
└──────┬───────┘        └──────────▲──────────┘        └───────▲──────┘
       │ (2) sérialise en binaire             (4) désérialise │
       │     + prefixe [magic byte|ID schema]                 │
       ▼                                                        │
┌────────────────────────────────────────────────────────────┐│
│                     Topic Kafka "user-events"                ││
│   message = clé (userId) + valeur (bytes Avro)               │┘
└────────────────────────────────────────────────────────────┘
                                          (3) le consumer lit les bytes,
                                          extrait l'ID de schéma, et
                                          interroge la Schema Registry
                                          pour savoir comment les décoder
```

Détail des étapes :

1. Le producer construit un objet Java généré à partir du schéma (`UserEvent`, via `avro-maven-plugin`).
2. `KafkaAvroSerializer` (fourni par Confluent) sérialise cet objet en binaire Avro. **Avant** l'envoi, il vérifie auprès de la Schema Registry si ce schéma exact existe déjà pour le sujet (`subject`) `user-events-value` ; sinon il l'enregistre (si compatible) et récupère son **ID**. Le message final envoyé sur Kafka commence par : `[magic byte (1 octet)][ID du schéma (4 octets)][données Avro binaires]`.
3. Le message transite par le topic Kafka comme n'importe quel message (Kafka ne comprend pas Avro, il transporte juste des bytes).
4. Côté consumer, `KafkaAvroDeserializer` lit l'ID de schéma préfixé, va chercher (ou retrouve en cache) le schéma correspondant dans la Schema Registry, et l'utilise pour décoder les bytes en objet Java fortement typé.

## 3. Structure du projet

```
kafka-avro-demo/
├── docker-compose.yml              # Zookeeper + Kafka + Schema Registry + Kafka UI
├── pom.xml                         # Dépendances + plugin de génération Avro
├── src/main/avro/
│   ├── user-event.avsc             # Schéma utilisé par le producer/consumer (v2, avec phoneNumber)
│   └── order-event.avsc            # Second exemple : record imbriqué, array, map
├── src/main/java/com/example/kafkaavrodemo/
│   ├── KafkaAvroDemoApplication.java
│   ├── config/
│   │   ├── KafkaProducerConfig.java     # ProducerFactory + KafkaTemplate (Avro)
│   │   ├── KafkaConsumerConfig.java     # ConsumerFactory + ListenerContainerFactory (Avro)
│   │   └── KafkaTopicConfig.java        # Création déclarative du topic "user-events"
│   ├── producer/UserEventProducer.java  # Service d'envoi
│   ├── consumer/UserEventConsumer.java  # @KafkaListener
│   ├── controller/
│   │   ├── UserEventController.java     # POST /api/events/user (pour tester facilement)
│   │   └── GlobalExceptionHandler.java
│   └── dto/CreateUserEventRequest.java  # DTO REST (séparé du schéma Avro, volontairement)
├── src/main/resources/application.yml
├── src/test/java/.../UserEventControllerTest.java
└── docs/avro-schema-evolution/
    ├── user-event-v1.avsc          # Schéma "avant" (documentation uniquement)
    └── user-event-v2.avsc          # Schéma "après" (= celui utilisé dans src/main/avro)
```

Notez que **les classes Java `UserEvent`, `EventType`, `OrderEvent`, `Address`, `OrderItem` ne sont pas écrites à la main** : elles sont générées automatiquement par `avro-maven-plugin` à partir des `.avsc`, lors de `mvn compile` (dans `target/generated-sources/avro`). C'est pour cela que vous ne les trouverez pas dans `src/main/java`.

## 4. La compatibilité de schéma (le cœur du sujet)

Le `docker-compose.yml` configure la Schema Registry avec `SCHEMA_REGISTRY_SCHEMA_COMPATIBILITY_LEVEL: BACKWARD`. Les principaux modes possibles :

| Mode | Signification | Ce que ça autorise |
|---|---|---|
| **BACKWARD** (par défaut Confluent) | Le **nouveau** schéma peut lire des données écrites avec l'**ancien** schéma | Supprimer un champ, ou ajouter un champ **avec valeur par défaut** |
| **FORWARD** | L'**ancien** schéma peut lire des données écrites avec le **nouveau** schéma | Ajouter un champ, ou supprimer un champ **qui avait une valeur par défaut** |
| **FULL** | BACKWARD **et** FORWARD à la fois | Uniquement ajout/suppression de champs avec valeur par défaut |
| **NONE** | Aucune vérification | Déconseillé en production |

Dans ce projet, `user-event.avsc` illustre le cas le plus courant : on est passé de la v1 (`docs/avro-schema-evolution/user-event-v1.avsc`) à la v2 (`user-event-v2.avsc`, identique à celle utilisée dans `src/main/avro`) en **ajoutant le champ `phoneNumber`** avec un type union `["null", "string"]` et `"default": null`. C'est une évolution **BACKWARD-compatible** : un consumer déployé avec le nouveau schéma (v2) peut toujours lire d'anciens messages écrits en v1 (il recevra simplement `phoneNumber = null`).

**Règles d'or pour ne jamais casser la compatibilité :**
- Toujours donner une **valeur par défaut** à un champ nouvellement ajouté.
- Ne jamais renommer un champ existant (utiliser plutôt `aliases` si besoin).
- Ne jamais changer le type d'un champ existant de façon incompatible (ex : `string` → `int`).
- Ne jamais rendre obligatoire un champ qui était optionnel (ou l'inverse) sans réfléchir au mode de compatibilité choisi.

## 5. Prérequis

- Docker + Docker Compose
- JDK 17+
- Maven 3.9+ (ou le wrapper `./mvnw` si vous en ajoutez un)

## 6. Lancer le projet

**Étape 1 — Démarrer l'infrastructure Kafka locale :**

```bash
cd kafka-avro-demo
docker-compose up -d
```

Vérifiez que tout tourne (peut prendre 30-60 secondes) :

```bash
docker-compose ps
```

- Kafka UI : http://localhost:8080
- Schema Registry : http://localhost:8081

**Étape 2 — Compiler le projet (génère les classes Avro) :**

```bash
mvn clean compile
```

Vous pouvez vérifier que les classes ont bien été générées :

```bash
find target/generated-sources/avro -name "*.java"
# -> UserEvent.java, EventType.java, OrderEvent.java, Address.java, OrderItem.java
```

**Étape 3 — Lancer l'application Spring Boot :**

```bash
mvn spring-boot:run
```

L'application démarre sur `http://localhost:8090`.

## 7. Tester l'envoi et la réception d'un message

**Envoyer un événement via l'API REST :**

```bash
curl -X POST http://localhost:8090/api/events/user \
  -H "Content-Type: application/json" \
  -d '{
        "userId": "u-123",
        "email": "alice@example.com",
        "eventType": "CREATED",
        "phoneNumber": "+33612345678"
      }'
```

Réponse attendue (partition/offset peuvent varier) :

```json
{ "eventId": "…", "topic": "user-events", "partition": 0, "offset": 0 }
```

Dans les logs de l'application, vous devriez voir à la fois le log du **producer** ("Evenement envoye avec succes...") et celui du **consumer** ("Evenement recu...").

**Vérifier le schéma enregistré dans la Schema Registry :**

```bash
# Liste des "subjects" (un par topic+clé/valeur ayant déjà reçu un message)
curl http://localhost:8081/subjects

# Dernière version du schéma pour la valeur du topic "user-events"
curl http://localhost:8081/subjects/user-events-value/versions/latest
```

**Consommer les messages "à la main" (sans passer par l'appli Spring), avec l'outil Confluent :**

```bash
docker exec -it schema-registry kafka-avro-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic user-events \
  --property schema.registry.url=http://schema-registry:8081 \
  --from-beginning
```

**Explorer visuellement** : ouvrez http://localhost:8080 (Kafka UI) pour voir le topic, ses partitions, les messages décodés automatiquement grâce à la Schema Registry, ainsi que l'historique des schémas.

## 8. Tester une évolution de schéma vous-même

1. Ouvrez `src/main/avro/user-event.avsc`.
2. Ajoutez un nouveau champ optionnel, par exemple :
   ```json
   { "name": "loyaltyPoints", "type": ["null", "int"], "default": null }
   ```
3. Recompilez (`mvn clean compile`) : la classe `UserEvent` générée aura une nouvelle méthode `getLoyaltyPoints()`.
4. Relancez l'application et envoyez un nouvel événement : la Schema Registry enregistrera automatiquement une **version 2** du schéma (car compatible BACKWARD), sans rien casser pour les anciens messages déjà présents dans le topic.
5. Essayez maintenant de faire une modification **incompatible** (ex : changer `email` de `string` vers `int`) : l'envoi échouera avec une erreur du type `SchemaRegistryException: Schema being registered is incompatible with an earlier schema`. C'est exactement le filet de sécurité qu'apporte Avro + Schema Registry.

## 9. Aller plus loin

- **Tests d'intégration avec `@EmbeddedKafka`** : Spring Kafka fournit un broker Kafka embarqué pour les tests, mais il n'inclut pas de Schema Registry. Pour tester la sérialisation Avro sans dépendances externes, il faut utiliser `MockSchemaRegistryClient` (fourni par `kafka-schema-registry-client` en `test-jar`) à la place du vrai client HTTP. C'est une bonne piste d'approfondissement une fois ce projet pris en main.
- **Dead Letter Topic (DLT)** : dans une vraie application, on ajouterait un `DefaultErrorHandler` avec un `DeadLetterPublishingRecoverer` pour router les messages qui échouent systématiquement (erreur de désérialisation, exception métier) vers un topic dédié, plutôt que de bloquer indéfiniment la partition.
- **Avro vs Protobuf vs JSON Schema** : la Schema Registry Confluent supporte les trois formats. Avro reste le plus répandu dans l'écosystème Kafka historique, Protobuf gagne du terrain notamment côté gRPC/microservices polyglottes.
- **`OrderEvent`** (`src/main/avro/order-event.avsc`) : schéma volontairement plus riche (record imbriqué `Address`, tableau `items`, `map` `metadata`) pour explorer d'autres types Avro. Les classes sont générées mais aucun producer/consumer n'est branché dessus : à vous de l'implémenter en suivant le même modèle que `UserEventProducer`/`UserEventConsumer`, pour vous entraîner.

## 10. Dépannage rapide

| Symptôme | Cause probable |
|---|---|
| `Connection to node -1 could not be established` | Kafka pas encore démarré, ou mauvais port (`localhost:9092` hors docker, `kafka:29092` entre containers) |
| `Register operation failed... incompatible` | Le nouveau schéma casse la règle BACKWARD : voir section 8 |
| Le consumer ne reçoit rien | Vérifiez `group-id` (un nouveau `group-id` relit tout depuis `earliest`, un `group-id` déjà utilisé reprend où il s'était arrêté) |
| `ClassNotFoundException: com.example.kafkaavrodemo.avro.UserEvent` | Le code n'a pas été (re)généré : lancez `mvn clean compile` |
