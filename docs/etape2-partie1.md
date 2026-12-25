# Étape 2 — Partie 1 : préparation et conteneurisation des services

## 1. Objectif et architecture

L'objectif est de réaliser une architecture événementielle dans laquelle la réception d'une commande est découplée de son traitement métier. Le producteur enregistre les commandes dans PostgreSQL et publie des événements dans Kafka. Le consommateur traite ces événements de manière asynchrone et idempotente.

Les deux services sont développés en Java 21 avec Spring Boot 3.5.8, Spring Kafka, JDBC et Maven. Kafka 4.1.1 est utilisé en mode KRaft, sans ZooKeeper, avec un seul broker. PostgreSQL 17 héberge les données des deux services.

```mermaid
flowchart LR
    Client["Client HTTP"] -->|"POST /orders"| P["order-producer"]
    P -->|"INSERT + commit SQL"| O[("orders")]
    P -->|"Événement JSON — clé customerId"| K["Kafka — orders.created<br/>6 partitions"]
    K -->|"Confirmation de publication"| P
    P -->|"HTTP 201"| Client
    K -->|"Consommation"| W["ledger-worker"]
    W -->|"Latence puis INSERT + commit SQL"| L[("ledger_entries")]
    W -->|"Commit de l'offset"| K
    subgraph DB["PostgreSQL"]
        O
        L
    end
```

La réponse HTTP 201 confirme la persistance de la commande et la publication de son événement dans Kafka. Elle ne signifie pas que le consommateur a déjà terminé son traitement.

## 2. Modèle de données

Le schéma est défini dans [`sql/01-schema.sql`](../sql/01-schema.sql). Deux tables sont utilisées dans une même base PostgreSQL.

```mermaid
erDiagram
    orders {
        UUID order_id PK
        VARCHAR customer_id
        NUMERIC amount
        TIMESTAMPTZ created_at
    }
    ledger_entries {
        UUID order_id PK, FK
        VARCHAR customer_id
        NUMERIC amount
        TIMESTAMPTZ event_created_at
        TIMESTAMPTZ processed_at
        VARCHAR worker_id
        INTEGER kafka_partition
        BIGINT kafka_offset
    }
    orders ||--o| ledger_entries : "donne lieu à"
```

- **`orders`** : commandes reçues par le producteur. Chaque commande possède un UUID comme clé primaire.
- **`ledger_entries`** : écritures réalisées par les consommateurs. L'identifiant de commande est à la fois une clé primaire et une clé étrangère vers `orders`. Une commande peut donc avoir au plus une écriture.
- Les champs `worker_id`, `kafka_partition` et `kafka_offset` permettent de déterminer quelle instance a traité un événement et de retrouver sa position dans Kafka.
- Le montant est de type `NUMERIC(14,2)` en SQL et `BigDecimal` en Java, afin de conserver une représentation décimale exacte. Une contrainte impose un montant strictement positif.

L'idempotence s'appuie directement sur l'unicité de l'identifiant de commande en base, et non sur une vérification préalable en mémoire susceptible de conduire à une condition de concurrence.

## 3. Service producteur — order-producer

Sources : [`order-producer/`](../order-producer/).

Le service expose une API HTTP `POST /orders` qui reçoit un identifiant client et un montant. Les entrées sont validées : identifiant non vide, de 128 caractères au maximum, montant strictement positif compris entre 0,01 et 999999999999,99 avec au plus deux décimales.

La création d'une commande suit les étapes suivantes :

1. Validation de la requête.
2. Génération d'un UUID et d'un horodatage UTC.
3. Sérialisation de l'événement JSON.
4. Insertion de la commande dans PostgreSQL et validation de la transaction SQL.
5. Publication de l'événement sur le topic `orders.created`, en utilisant l'identifiant client comme clé Kafka.
6. Attente de la confirmation du broker.
7. Retour d'une réponse HTTP 201.

Dans `OrderService`, l'appel suivant attend explicitement le résultat de la publication :

```java
kafka.send(topic, order.customerId(), payload)
        .get(ackTimeoutMs, TimeUnit.MILLISECONDS);
```

La configuration du producteur utilise `acks=all` et `enable.idempotence=true`. Avec un seul broker et un facteur de réplication de 1, cette confirmation ne constitue pas une garantie de réplication sur plusieurs machines.

En cas d'échec ou d'expiration du délai d'attente de confirmation Kafka, le service renvoie HTTP 503 avec l'identifiant de la commande déjà persistée. Une requête invalide est rejetée avec HTTP 400.

## 4. Service consommateur — ledger-worker

Sources : [`ledger-worker/`](../ledger-worker/).

### Groupe de consommateurs et partitionnement

Toutes les instances utilisent le même groupe de consommateurs, `ledger-workers` par défaut. Kafka répartit les partitions du topic entre les membres du groupe. L'utilisation de l'identifiant client comme clé permet de conserver les événements d'un même client dans la même partition, tant que le partitionnement reste inchangé.

L'ordre est garanti à l'intérieur d'une partition pour les événements tels qu'ils y ont été publiés, mais pas globalement entre les partitions ni selon l'ordre d'arrivée de requêtes HTTP concurrentes.

### Traitement et idempotence

Le worker désérialise et valide l'événement, simule une latence de traitement de 150 ms par défaut, puis effectue une insertion transactionnelle de l'écriture. La requête SQL utilise :

```sql
ON CONFLICT (order_id) DO NOTHING
```

En cas de nouvelle livraison d'un événement déjà traité, la clé primaire empêche l'insertion d'une seconde écriture. L'écriture initiale, notamment l'instance qui l'a traitée et son horodatage, reste inchangée.

### Gestion des offsets

L'auto-commit Kafka est désactivé et le listener utilise le mode `MANUAL_IMMEDIATE`. Le commit de l'offset est demandé uniquement lorsque la méthode transactionnelle du repository a terminé avec succès :

```java
boolean inserted = repository.insert(
        event, workerId, record.partition(), record.offset());
ack.acknowledge();
```

Ainsi, un échec SQL ne valide pas l'offset. Si une panne survient après le commit SQL mais avant le commit Kafka, l'événement peut être livré de nouveau. Son insertion est alors ignorée en raison de la contrainte d'unicité, puis son offset est validé. La stratégie de reprise retente les messages en échec au lieu de les ignorer silencieusement.

## 5. Configuration et conteneurisation

Les deux services sont configurables par variables d'environnement afin de pouvoir utiliser les mêmes images localement et sur Kubernetes.

| Variable | Valeur locale dans Docker Compose | Service |
|---|---|---|
| `DB_URL` | `jdbc:postgresql://postgres:5432/ordersdb` | Les deux |
| `DB_USER` | `orders` | Les deux |
| `DB_PASSWORD` | Mot de passe local de développement | Les deux |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Les deux |
| `KAFKA_TOPIC` | `orders.created` | Les deux |
| `KAFKA_ACK_TIMEOUT_MS` | `15000` (par défaut) | Producteur |
| `HTTP_PORT` | `8080` (en Compose, configure le port publié sur le poste) | Producteur |
| `KAFKA_GROUP_ID` | `ledger-workers` | Consommateur |
| `WORKER_DELAY_MS` | `150` | Consommateur |
| `WORKER_ID` | Nom d'hôte du conteneur par défaut | Consommateur |

Les Dockerfiles sont multi-stage : Maven compile et teste les applications avec Java 21, puis une image JRE 21 exécute le JAR sous un utilisateur non-root.

- [Dockerfile du producteur](../order-producer/Dockerfile)
- [Dockerfile du consommateur](../ledger-worker/Dockerfile)

Le fichier [`compose.yaml`](../compose.yaml) permet de démarrer PostgreSQL, Kafka, une tâche d'initialisation du topic et les deux services Java. Les données de Kafka et PostgreSQL sont conservées dans des volumes nommés. Seule l'API du producteur est publiée sur le poste, à l'adresse `127.0.0.1:8080`.

Lors du déploiement Kubernetes, les paramètres seront fournis par des ConfigMaps et des Secrets, et le nom du Pod sera injecté dans `WORKER_ID` via la Downward API.

## 6. Vérification du fonctionnement local

Les vérifications suivantes ont été effectuées sous Ubuntu 24.04 dans WSL2 (Windows 11), le 25 décembre 2026, indépendamment de Minikube.

### 6.1. Construction des images et démarrage de l'architecture

Depuis la racine du dépôt :

```bash
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
```

![État des conteneurs Docker Compose](screenshots/step_2/part_1/01-compose-status.png)

**Résultat :** PostgreSQL et Kafka sont dans l'état `healthy`. Les deux services Java sont démarrés et la tâche `kafka-init` s'est terminée avec le code 0, ce qui indique que la création du topic a réussi.

La construction des images s'est terminée avec succès. Les Dockerfiles incluent la phase de tests Maven dans le build.

### 6.2. Création du topic Kafka

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --describe --topic orders.created
```

![Description du topic orders.created](screenshots/step_2/part_1/02-kafka-topic.png)

**Résultat :** le topic `orders.created` possède six partitions, numérotées de 0 à 5, avec un facteur de réplication de 1. Chaque partition dispose du broker 1 comme leader et réplique synchronisée, conformément à l'architecture mono-broker.

### 6.3. Création d'une commande

```bash
curl -i -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"client-42","amount":42.50}'
```

![Réponse HTTP 201 à la création d'une commande](screenshots/step_2/part_1/03-create-order.png)

**Résultat :** l'API retourne HTTP 201 et la commande suivante :

```json
{
  "orderId": "66bec350-3ad1-4061-9bab-25d3f5cfecc7",
  "customerId": "client-42",
  "amount": 42.50,
  "createdAt": "2026-12-25T22:18:37.469573376Z"
}
```

Le retour HTTP 201 indique que le producteur a franchi la persistance SQL et l'attente de confirmation Kafka.

### 6.4. Persistance et traitement de la commande

```bash
docker compose exec postgres psql -U orders -d ordersdb \
  -c "SELECT * FROM orders;"

docker compose exec postgres psql -U orders -d ordersdb \
  -c "SELECT * FROM ledger_entries;"
```

![Contenu des tables orders et ledger_entries](screenshots/step_2/part_1/04-database-tables.png)

**Résultat :** le même identifiant de commande est présent dans les deux tables, avec le client `client-42` et le montant 42,50. L'écriture a été traitée par le conteneur `e4b947c348a9`, sur la partition 3, à l'offset 0. Le champ `processed_at` est renseigné.

Le chemin complet HTTP → PostgreSQL → Kafka → consommateur → PostgreSQL est ainsi vérifié. L'horodatage de traitement est postérieur à celui de création ; leur différence inclut les délais de publication, de consommation et d'accès à la base, et ne constitue pas une mesure isolée de la latence artificielle.

Pour consulter les logs du worker :

```bash
docker compose logs --tail=20 ledger-worker
```

![Logs du consommateur ledger-worker](screenshots/step_2/part_1/05-worker-logs.png)

Les logs permettent notamment de suivre le rattachement au groupe de consommateurs, l'assignation des partitions et le traitement des événements. La présence de l'écriture dans `ledger_entries` constitue la preuve de persistance.

### 6.5. Validation des paramètres

```bash
curl -i -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"","amount":-10}'
```

![Réponse HTTP 400 pour une commande invalide](screenshots/step_2/part_1/06-invalid-order.png)

**Résultat :** le serveur renvoie HTTP 400 (Bad Request), comme attendu pour un identifiant client vide et un montant négatif.

### 6.6. Test d'intégration et vérification de l'idempotence

Le script [`scripts/smoke_test.py`](../scripts/smoke_test.py) automatise les tests de bout en bout :

```bash
python3 scripts/smoke_test.py
```

![Résultat du test d'intégration](screenshots/step_2/part_1/07-smoke-test.png)

Le test s'est terminé avec succès (`PASS`). Il a notamment vérifié :

1. Le rejet de deux requêtes invalides.
2. La création et la persistance de trois commandes distinctes.
3. Le traitement des trois événements par le consommateur.
4. L'absence de backlog avant la republication.
5. La republication directe dans Kafka de l'un des événements déjà traités, avec le même UUID et la même clé client.
6. La consommation du message republié et le rattrapage des offsets Kafka.
7. La conservation exacte des écritures initiales et l'absence de ligne supplémentaire dans `ledger_entries`.

Ce test reproduit une livraison en double réelle sur Kafka. Il confirme l'effet idempotent sur la base de données. Il ne simule toutefois pas un arrêt brutal du worker entre les deux commits.

### 6.7. Vérification des offsets du consumer group

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 \
  --describe --group ledger-workers
```

![Offsets et lag du groupe ledger-workers](screenshots/step_2/part_1/08-consumer-offsets.png)

| Partition | Current offset | Log-end offset | Lag |
|---:|---:|---:|---:|
| 0 | – | 0 | – |
| 1 | – | 0 | – |
| 2 | – | 0 | – |
| 3 | 1 | 1 | 0 |
| 4 | – | 0 | – |
| 5 | 4 | 4 | 0 |

Les quatre commandes distinctes (une commande manuelle et trois commandes du test automatisé), ainsi que la republication d'un événement, représentent cinq messages Kafka : un sur la partition 3 et quatre sur la partition 5.

Pour les deux partitions non vides, l'offset validé est égal à l'offset de fin du journal : le lag est nul. Les autres partitions n'ont reçu aucun événement et ne possèdent pas encore d'offset validé. Les six partitions sont assignées au même consommateur.

Cette situation servira de référence pour la partie 3 du TP, lors de la comparaison de différents nombres de réplicas.

## 7. Conclusion et limites

Les tests locaux valident les deux services conteneurisés, la création du topic à six partitions, le flux événementiel, le contrôle des entrées, la persistance des écritures et leur idempotence lors d'une livraison en double. Les offsets montrent que l'ensemble des messages publiés a été consommé.

L'architecture respecte la séquence SQL puis Kafka demandée dans le TP. Cette séquence présente néanmoins une limite : une panne entre le commit SQL et la publication Kafka peut laisser une commande sans événement. Un *transactional outbox* constituerait une amélioration pour traiter cette situation. De même, l'idempotence du producteur Kafka ne rend pas les requêtes HTTP idempotentes, puisqu'une nouvelle requête génère un autre UUID.

Le consommateur suit un modèle de livraison au moins une fois avec effet SQL idempotent. Il ne garantit pas une sémantique « exactly once » de bout en bout. La politique de retry illimité évite de passer silencieusement les événements en échec, mais un événement définitivement invalide peut bloquer le traitement ; un topic de type dead-letter et une politique de récupération seraient à envisager en production.

**La partie 1 est validée en environnement local.** La prochaine étape consiste à déployer les mêmes services sur Kubernetes, avant de mesurer l'effet de la répartition des six partitions entre plusieurs consommateurs.

## Annexes : commandes de reprise

Arrêt de la stack locale et reprise en conservant les volumes :

```bash
docker compose down
docker compose up -d
```

Ne pas utiliser `docker compose down -v` sauf en cas de suppression volontaire des données de test. Le schéma SQL est initialisé lors de la création du volume PostgreSQL.

Les tests Maven peuvent être relancés séparément :

```bash
mvn -f order-producer/pom.xml test
mvn -f ledger-worker/pom.xml test
```

## Références techniques

- [Spring Kafka — gestion des confirmations et offsets](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html)
- [Spring Boot 3.5.8](https://spring.io/blog/2025/11/20/spring-boot-3-5-8-available-now/)
- [Apache Kafka — distributions et images Docker](https://kafka.apache.org/downloads/)
