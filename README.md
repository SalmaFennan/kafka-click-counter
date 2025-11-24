Kafka Click Counter - Application de Comptage en Temps Réel

# Description du Projet

Ce projet est une application complète de comptage de clics en temps réel développée dans le cadre du cours de Big Data Processing. Il démontre l'utilisation de Apache Kafka, Kafka Streams, et Spring Boot dans une architecture microservices.

L'application permet aux utilisateurs de cliquer sur un bouton via une interface web, et chaque clic est traité en temps réel par Kafka Streams pour calculer des statistiques (nombre total de clics, clics par utilisateur).


# Objectifs Pédagogiques

Ce projet m'a permis d'apprendre et de mettre en pratique :



✅ Apache Kafka : Production et consommation de messages

✅ Kafka Streams : Traitement de flux de données en temps réel

✅ Spring Boot : Développement d'applications web et d'APIs REST

✅ Architecture Microservices : Communication entre services via Kafka

✅ Docker : Containerisation de Kafka

✅ Maven : Gestion des dépendances et build



# Architecture du Système

Le système est composé de 3 microservices qui communiquent via 2 topics Kafka :

┌─────────────────────────────────────────────────────────────┐

│                    UTILISATEUR                              │

└──────────────────────┬──────────────────────────────────────┘

&nbsp;                      │ Clic sur bouton

&nbsp;                      ▼

┌─────────────────────────────────────────────────────────────┐

│              1. PRODUCER WEB (Port 8081)                    │

│              click-producer (Spring Boot)                   │

│  - Interface web avec bouton "Cliquez ici"                  │

│  - Envoie chaque clic à Kafka (userId + "click")            │

└──────────────────────┬──────────────────────────────────────┘

&nbsp;                      │ KafkaTemplate.send()

&nbsp;                      ▼

┌─────────────────────────────────────────────────────────────┐

│                 TOPIC KAFKA: "clicks"                       │

│           Message: key=userId, value="click"                │

└──────────────────────┬──────────────────────────────────────┘

&nbsp;                      │ KStream

&nbsp;                      ▼

┌─────────────────────────────────────────────────────────────┐

│         2. STREAM PROCESSOR (Port 8082)                     │

│         click-stream-processor (Kafka Streams)              │

│  - Consomme le topic "clicks"                               │

│  - Groupe par userId                                        │

│  - Compte les clics par utilisateur (.count())              │

│  - Calcule aussi le total global                            │

│  - Publie les résultats dans "click-counts"                 │

└──────────────────────┬──────────────────────────────────────┘

&nbsp;                      │ KTable.toStream().to()

&nbsp;                      ▼

┌─────────────────────────────────────────────────────────────┐

│              TOPIC KAFKA: "click-counts"                    │

│       Messages: key=userId, value=count (String)            │

│                 key="TOTAL", value=totalCount               │

└──────────────────────┬──────────────────────────────────────┘

&nbsp;                      │ @KafkaListener

&nbsp;                      ▼

┌─────────────────────────────────────────────────────────────┐

│            3. CONSUMER API (Port 8083)                      │

│            click-consumer-api (Spring Boot)                 │

│  - Consomme le topic "click-counts"                         │

│  - Stocke les comptages en mémoire (ConcurrentHashMap)      │

│  - Expose une API REST pour consulter les statistiques      │

└──────────────────────┬──────────────────────────────────────┘

&nbsp;                      │ REST API

&nbsp;                      ▼

┌─────────────────────────────────────────────────────────────┐

│                      CLIENT / POSTMAN                       │

│         GET /clicks/count → {"totalClicks": 42}             │

└─────────────────────────────────────────────────────────────┘



📦 Structure du Projet

kafka-click-counter-project/

│

├── click-producer/                    # Microservice 1 : Producer Web

│   ├── src/main/java/ma/enset/clickproducer/

│   │   ├── ClickProducerApplication.java

│   │   ├── controller/

│   │   │   └── ClickController.java         # Endpoint POST /click

│   │   └── service/

│   │       └── ClickProducerService.java    # Envoi à Kafka

│   ├── src/main/resources/

│   │   ├── application.properties           # Config Kafka (port 8081)

│   │   └── templates/

│   │       └── index.html                   # Interface web avec bouton

│   └── pom.xml

│

├── click-stream-processor/            # Microservice 2 : Kafka Streams

│   ├── src/main/java/ma/enset/clickstreamprocessor/

│   │   ├── ClickStreamProcessorApplication.java

│   │   └── service/

│   │       └── ClickStreamProcessor.java    # Logique Kafka Streams

│   ├── src/main/resources/

│   │   └── application.properties           # Config Streams (port 8082)

│   └── pom.xml

│

├── click-consumer-api/                # Microservice 3 : API REST

│   ├── src/main/java/ma/enset/clickconsumerapi/

│   │   ├── ClickConsumerApiApplication.java

│   │   ├── controller/

│   │   │   └── ClickCountController.java    # Endpoints REST

│   │   └── service/

│   │       └── ClickConsumerService.java    # @KafkaListener

│   ├── src/main/resources/

│   │   └── application.properties           # Config Consumer (port 8083)

│   └── pom.xml

│

├── kafka-infrastructure/              # Infrastructure Docker

│   └── docker-compose.yml                   # Kafka en conteneur

│

└── README.md                          # Ce fichier



🔄 Flux de Données Détaillé

1️⃣ Envoi d'un clic (Producer)

java// ClickProducerService.java

public void sendClick(String userId) {

&nbsp;   kafkaTemplate.send("clicks", userId, "click");

}

Message Kafka :

Topic: clicks

Key: "user123"

Value: "click"

Partition: 0 (calculée automatiquement)

2️⃣ Traitement du flux (Kafka Streams)

java// ClickStreamProcessor.java



// 1. Lire le stream

KStream<String, String> clicksStream = builder.stream("clicks");



// 2. Grouper par userId et compter

KTable<String, Long> clickCountsByUser = clicksStream

&nbsp;   .groupByKey()

&nbsp;   .count();



// 3. Convertir en String et publier

clickCountsByUser

&nbsp;   .toStream()

&nbsp;   .mapValues(count -> String.valueOf(count))

&nbsp;   .to("click-counts");



// 4. Calculer le total global

KTable<String, Long> totalClicks = clicksStream

&nbsp;   .groupBy((key, value) -> "TOTAL")

&nbsp;   .count();

Messages produits dans "click-counts" :

Key: "user123" → Value: "1"

Key: "user123" → Value: "2"

Key: "user123" → Value: "3"

Key: "TOTAL"   → Value: "3"

3️⃣ Consommation et exposition (Consumer API)

java// ClickConsumerService.java

@KafkaListener(topics = "click-counts")

public void consumeClickCounts(String message, ConsumerRecord<String, String> record) {

&nbsp;   String key = record.key();

&nbsp;   long count = Long.parseLong(message);

&nbsp;   

&nbsp;   if ("TOTAL".equals(key)) {

&nbsp;       totalClicks = count;

&nbsp;   } else {

&nbsp;       clickCounts.put(key, count);

&nbsp;   }

}



🚀 Installation et Démarrage

Prérequis



Java 21 : Télécharger

Maven 3.8+ : Télécharger

Docker Desktop : Télécharger

Git : Télécharger



Étape 1 : Cloner le projet

bashgit clone https://github.com/VOTRE\_USERNAME/kafka-click-counter.git

cd kafka-click-counter

Étape 2 : Démarrer Kafka avec Docker

bashcd kafka-infrastructure

docker-compose up -d

Vérifier que Kafka tourne :

bashdocker ps

Étape 3 : Créer les topics Kafka

bash# Topic pour les clics

docker exec -it broker /opt/kafka/bin/kafka-topics.sh \\

&nbsp; --create --topic clicks \\

&nbsp; --bootstrap-server localhost:9092 \\

&nbsp; --partitions 3 \\

&nbsp; --replication-factor 1



\# Topic pour les comptages

docker exec -it broker /opt/kafka/bin/kafka-topics.sh \\

&nbsp; --create --topic click-counts \\

&nbsp; --bootstrap-server localhost:9092 \\

&nbsp; --partitions 3 \\

&nbsp; --replication-factor 1



\# Vérifier les topics créés

docker exec -it broker /opt/kafka/bin/kafka-topics.sh \\

&nbsp; --list --bootstrap-server localhost:9092

Étape 4 : Lancer les microservices

⚠️ Important : Lancez dans cet ordre !

1️⃣ Stream Processor (doit être lancé en premier)

bashcd click-stream-processor

mvn clean install

mvn spring-boot:run

Attendez le message : ✅ Kafka Streams démarré !

2️⃣ Consumer API

bashcd click-consumer-api

mvn clean install

mvn spring-boot:run

3️⃣ Producer Web

bashcd click-producer

mvn clean install

mvn spring-boot:run

Étape 5 : Accéder à l'application



Interface Web : http://localhost:8081

API REST : http://localhost:8083/clicks/count





📊 Endpoints de l'API REST

1\. Obtenir le total de clics

httpGET http://localhost:8083/clicks/count

Réponse :

json{

&nbsp; "totalClicks": 42,

&nbsp; "timestamp": 1732467890123

}

2\. Obtenir les clics d'un utilisateur

httpGET http://localhost:8083/clicks/count/user/user123

Réponse :

json{

&nbsp; "userId": "user123",

&nbsp; "clicks": 15,

&nbsp; "timestamp": 1732467890123

}

3\. Obtenir tous les comptages

httpGET http://localhost:8083/clicks/count/all

Réponse :

json{

&nbsp; "totalClicks": 42,

&nbsp; "clicksByUser": {

&nbsp;   "user123": 15,

&nbsp;   "user456": 12,

&nbsp;   "user789": 15

&nbsp; },

&nbsp; "timestamp": 1732467890123

}



🧪 Tests et Vérification

Test 1 : Interface Web



Ouvrez http://localhost:8081

Entrez un userId (ex: "user123")

Cliquez plusieurs fois sur le bouton

Le compteur local augmente



Test 2 : Vérifier dans Kafka

Voir les messages du topic "clicks" :

bashdocker exec -it broker /opt/kafka/bin/kafka-console-consumer.sh \\

&nbsp; --topic clicks \\

&nbsp; --bootstrap-server localhost:9092 \\

&nbsp; --from-beginning \\

&nbsp; --property print.key=true \\

&nbsp; --property key.separator=" : "

Voir les comptages du topic "click-counts" :

bashdocker exec -it broker /opt/kafka/bin/kafka-console-consumer.sh \\

&nbsp; --topic click-counts \\

&nbsp; --bootstrap-server localhost:9092 \\

&nbsp; --from-beginning \\

&nbsp; --property print.key=true \\

&nbsp; --property key.separator=" : "

Test 3 : API REST avec cURL

bash# Total

curl http://localhost:8083/clicks/count



\# Par utilisateur

curl http://localhost:8083/clicks/count/user/user123



\# Tous les comptages

curl http://localhost:8083/clicks/count/all



🛠️ Technologies Utilisées

TechnologieVersionUtilisationJava21Langage de programmationSpring Boot3.2.0Framework microservicesApache KafkaLatestMessage brokerKafka StreamsInclusTraitement de fluxThymeleaf3.2.0Moteur de templatesMaven3.8+Gestion des dépendancesDockerLatestContainerisation KafkaLombokLatestRéduction du code boilerplate



📚 Concepts Kafka Mis en Œuvre

1\. Producer API



Envoi de messages vers un topic

Utilisation de KafkaTemplate (Spring)

Messages avec clé et valeur



2\. Consumer API



Consommation de messages depuis un topic

Utilisation de @KafkaListener (Spring)

Groupes de consommateurs



3\. Kafka Streams API



KStream : Flux de données

KTable : Vue matérialisée (agrégations)

groupByKey() : Groupement par clé

count() : Comptage

toStream() : Conversion KTable → KStream



4\. Topics et Partitions

2 topics : clicks et click-counts

3 partitions par topic (parallélisme)

Replication factor = 1 (développement)


# Realisation 
### Interface Web de Click Producer
![Interface Web](screenshots/web.png)
*Interface utilisateur permettant d'envoyer des clics à Kafka*

### Réponse de l'API REST

![API Response](screenshots/count.png)

*Endpoint GET /clicks/count retournant le total de clics*

### Topics Kafka et code

![click-consumer-api.png](screenshots/click-consumer-api.png)
![click-consumer-api.png](screenshots/click-consumer-api.png)
![click-stream-processor.png](screenshots/click-stream-processor.png)
![kafka-infrastructure.png](screenshots/kafka-infrastructure.png)


*Liste des topics Kafka créés (clicks et click-counts)*

### Architecture en action

![Architecture](screenshots/architecture.png)

*Les 3 microservices en cours d'exécution*


🎓 Ce que j'ai Appris

Compétences Techniques

✅ Architecture Microservices



Séparation des responsabilités (Producer, Processor, Consumer)

Communication asynchrone via Kafka

Gestion de plusieurs applications Spring Boot



✅ Apache Kafka



Comprendre les concepts : Topics, Partitions, Offsets

Configurer des producers et consumers

Créer et gérer des topics



✅ Kafka Streams



Traiter des flux de données en temps réel

Utiliser les opérations de stream processing (groupBy, count, aggregate)

Gérer les états avec KTable



✅ Spring Boot \& Spring Kafka



Intégration Kafka avec Spring Boot

Configuration via application.properties

Utilisation de KafkaTemplate et @KafkaListener



✅ Docker



Containerisation d'applications

Utilisation de Docker Compose

Gestion des conteneurs



Compétences Transversales



📊 Analyse et conception d'architectures distribuées

🐛 Débogage d'applications multi-services

📝 Documentation technique

🔄 Gestion de versions avec Git

