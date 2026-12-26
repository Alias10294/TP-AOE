# Étape 2 — Partie 4 : questions de réflexion

Les réponses suivantes s'appuient sur les choix d'architecture de la [partie 1](etape2-partie1.md), le déploiement réalisé dans la [partie 2](etape2-partie2.md) et les mesures de scalabilité de la [partie 3](etape2-partie3.md).

## 1. Partitionnement et ordre

> Pourquoi utilise-t-on l'identifiant client comme clé Kafka plutôt que de laisser le partitionnement aléatoire ? Quelle garantie d'ordre obtient-on, et quelle en est la limite ?

L'identifiant client (`customerId`) est utilisé comme clé du message afin que les événements d'un même client soient dirigés vers la même partition du topic `orders.created`, tant que le partitionnement reste inchangé.

C'est le choix réalisé dans [OrderService.java](../order-producer/src/main/java/fr/aoe/producer/OrderService.java), lors de la publication de l'événement :

```java
kafka.send(topic, order.customerId(), payload)
```

Kafka conserve l'ordre d'écriture des messages **au sein d'une partition**. Les messages y sont identifiés par des offsets croissants. En utilisant la même clé pour toutes les commandes d'un client, elles sont lues dans l'ordre des offsets de cette partition. Dans notre implémentation, chaque worker utilise un seul consommateur et traite les événements séquentiellement : des commandes successives d'un même client ne sont donc pas traitées en parallèle par plusieurs workers du même groupe tant qu'elles sont affectées à la même partition.

Un partitionnement sans clé, ou une clé aléatoire par commande, pourrait répartir les événements d'un même client sur plusieurs partitions. Ils pourraient alors être traités simultanément et dans un ordre différent. Utiliser l'identifiant de commande comme clé serait également peu approprié si l'ordre recherché est celui des commandes d'un client.

Cette garantie possède toutefois plusieurs limites :

- **L'ordre n'est pas global.** Deux événements situés dans des partitions différentes n'ont pas d'ordre de consommation commun, même s'ils portent des dates proches.
- **L'ordre Kafka est celui du log.** Il ne correspond pas nécessairement à l'ordre de création des commandes dans PostgreSQL ou à leur horodatage lorsque plusieurs requêtes HTTP ou producteurs publient simultanément.
- **Le partitionnement doit rester stable.** Ajouter des partitions peut modifier la partition calculée pour une clé. Les anciens messages ne sont pas automatiquement redistribués ; une même clé peut donc se retrouver dans des partitions différentes avant et après le changement.
- **Une clé très fréquente peut concentrer la charge.** Tous les événements d'un même client restent sur une seule partition. Un client particulièrement actif peut ainsi limiter les possibilités de parallélisation.

Dans le benchmark de la partie 3, les clés clients ont été choisies pour produire une répartition équilibrée : chaque partition reçoit 300 messages par série de 1 800 commandes. Cette distribution facilite la mesure de la scalabilité, mais ne garantit pas une répartition aussi équilibrée dans une application réelle.

## 2. Idempotence et fiabilité

> Que se passe-t-il si un pod ledger-worker s'arrête brutalement après avoir écrit en base mais avant d'avoir committé son offset Kafka ? Comment votre conception gère-t-elle ce cas ?

Dans ce cas, l'écriture SQL existe déjà, mais Kafka n'a pas enregistré la progression du consommateur. Après l'arrêt du Pod et la réaffectation de la partition, le consommateur qui reprend son traitement repart du dernier offset validé pour le groupe. Il peut donc recevoir à nouveau l'événement qui avait déjà été traité.

C'est le comportement d'une stratégie de consommation **au moins une fois** (*at least once*) : la livraison peut être répétée, mais l'offset n'est pas volontairement validé avant la persistance du résultat.

Notre implémentation s'appuie sur trois mécanismes complémentaires :

1. L'auto-commit Kafka est désactivé (`enable-auto-commit: false`) et le mode d'acquittement est `manual_immediate` dans la [configuration de ledger-worker](../ledger-worker/src/main/resources/application.yaml).
2. L'insertion dans PostgreSQL est transactionnelle et l'acquittement n'est demandé qu'après le retour réussi de cette transaction, dans [LedgerListener.java](../ledger-worker/src/main/java/fr/aoe/worker/LedgerListener.java).
3. La table `ledger_entries` possède une clé primaire sur `order_id`. L'insertion effectuée par [LedgerRepository.java](../ledger-worker/src/main/java/fr/aoe/worker/LedgerRepository.java) utilise la clause suivante :

```sql
ON CONFLICT (order_id) DO NOTHING
```

La chronologie est donc la suivante :

```mermaid
sequenceDiagram
    participant K as Kafka
    participant W as Worker initial
    participant DB as PostgreSQL
    participant W2 as Worker de reprise
    K->>W: Événement de commande
    W->>DB: INSERT de l'écriture
    DB-->>W: Transaction validée
    Note over W: Arrêt avant validation de l'offset
    Note over K,W2: Réaffectation de la partition
    K->>W2: Même événement (offset non validé)
    W2->>DB: INSERT avec ON CONFLICT DO NOTHING
    DB-->>W2: Écriture déjà présente
    W2->>K: Validation de l'offset
```

Le second traitement ne crée pas de ligne supplémentaire et ne modifie pas l'écriture existante. Il peut néanmoins acquitter l'événement et permettre au groupe de poursuivre la consommation. Si le Pod s'arrête avant la validation de la transaction SQL, la reprise pourra au contraire effectuer l'insertion qui manquait.

Le [test de la partie 1](etape2-partie1.md), automatisé dans [smoke_test.py](../scripts/smoke_test.py), vérifie ce principe : un événement portant un identifiant de commande déjà traité est republié dans Kafka. Le groupe consomme ce doublon, résorbe son retard et les écritures existantes restent inchangées. Ce test prouve l'idempotence de l'insertion ; il ne simule pas directement une panne brutale au moment exact de l'acquittement.

Ainsi, le traitement d'un événement peut être effectué plusieurs fois, mais son **effet en base est idempotent pour un même identifiant de commande**. Il ne faut pas confondre cela avec une garantie générale de livraison ou d'exécution exactement une fois (*exactly once*). Les transactions PostgreSQL et les commits Kafka restent indépendants. D'autres effets de bord, tels qu'un appel à un service externe, nécessiteraient leur propre mécanisme d'idempotence.

Le producteur active par ailleurs l'idempotence Kafka pour limiter les doublons lors des renvois gérés par le client Kafka. Cela ne déduplique pas les nouvelles requêtes HTTP, qui génèrent chacune un nouvel identifiant de commande.

## 3. Scalabilité et partitions

> Pourquoi passer de 6 à 8 réplicas de ledger-worker n'augmente-t-il pas le parallélisme sur un topic à 6 partitions ? Quelle modification faudrait-il apporter pour permettre davantage de consommateurs actifs simultanément ?

Kafka affecte les partitions aux membres d'un même groupe de consommateurs de façon qu'une partition soit attribuée à un seul membre à la fois. Un membre peut traiter plusieurs partitions, mais une partition ne peut pas être divisée entre plusieurs consommateurs du même groupe.

Dans notre architecture, chaque Pod `ledger-worker` dispose d'un seul consommateur, tous les consommateurs rejoignent le groupe `ledger-workers` et le topic possède six partitions. Le nombre maximal de consommateurs actifs est donc :

```text
Consommateurs actifs au maximum = min(nombre de consommateurs, nombre de partitions)
```

Ce comportement a été observé expérimentalement dans la partie 3 :

| Réplicas | Consommateurs actifs | Affectation moyenne par consommateur actif | Débit de résorption (msg/s) |
|---:|---:|---:|---:|
| 1 | 1 | 6 partitions | 5,92 |
| 3 | 3 | 2 partitions | 16,85 |
| 6 | 6 | 1 partition | 29,63 |
| 8 | 6 | 1 partition | 29,02 |

Avec huit réplicas, deux consommateurs ne possèdent aucune partition. Leur présence consomme des ressources supplémentaires, mais ils ne contribuent pas au traitement des commandes. Le temps total observé est pratiquement identique : 60,44 s avec six réplicas et 59,90 s avec huit réplicas.

![Affectation des six partitions aux huit membres du groupe](screenshots/step_2/part_3/05-partition-assignment.png)

Pour permettre à huit consommateurs de travailler simultanément, il faut disposer d'**au moins huit partitions** dans le topic et d'au moins huit consommateurs dans le même groupe. Par exemple, sur un topic existant, le nombre de partitions pourrait être augmenté avec la commande suivante :

```bash
kubectl -n event-scale-tp exec kafka-0 -c kafka -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --alter --topic orders.created --partitions 8
```

Cette commande est donnée à titre d'exemple : elle n'a pas été exécutée dans le TP, afin de conserver les six partitions utilisées pour les mesures. Le manifeste d'initialisation du topic, le benchmark, qui suppose six partitions, et la limite de réplicas du [ScaledObject KEDA](../k8s/optional/keda-ledger-worker.yaml) devraient également être adaptés.

L'augmentation du nombre de partitions ne garantit pas à elle seule une amélioration proportionnelle du débit. La répartition des clés, les capacités des brokers, la base de données et les ressources disponibles restent déterminantes. De plus, comme expliqué dans la première question, un changement de partitionnement peut modifier l'affectation des clés et compromettre l'ordre des événements d'un même client pendant la transition. Une migration contrôlée, éventuellement vers un nouveau topic et après résorption des événements en attente, permet de maîtriser ce risque.

Créer un autre groupe de consommateurs ne constitue pas une solution équivalente : ce groupe lirait indépendamment les mêmes événements au lieu de partager le traitement de ceux-ci avec le groupe `ledger-workers`.

## 4. Limites de l'architecture

> Dans cette architecture, quel composant risque de devenir le goulot d'étranglement si l'on augmente fortement le nombre de producteurs et de consommateurs ? Quelle amélioration proposer pour l'alléger ?

Le composant le plus susceptible de devenir un goulot d'étranglement est **PostgreSQL**, car tous les producteurs et tous les consommateurs partagent la même instance de base de données. Le déploiement actuel ne comporte qu'un seul Pod PostgreSQL, alors que les deux services applicatifs peuvent être répliqués.

Pour chaque commande, le producteur effectue une insertion dans `orders`, puis le consommateur effectue une insertion dans `ledger_entries`. La base supporte donc au minimum deux insertions et deux validations de transactions par commande traitée, indépendamment du nombre de Pods Java.

Une augmentation importante de la charge peut provoquer :

- une saturation des connexions et des pools de connexions SQL ;
- une compétition accrue pour les ressources CPU et mémoire ;
- des coûts croissants de gestion des index, des contraintes et du journal de transactions (WAL) ;
- une saturation des accès au stockage persistant.

Le test de montée en charge fournit un débit de résorption de 29,63 msg/s à six workers, alors que le débit théorique fondé uniquement sur la latence artificielle est de 40 msg/s. Cet écart ne permet cependant pas d'affirmer que PostgreSQL était saturé pendant le TP : pour l'établir, il faudrait mesurer notamment la durée des transactions, les attentes de connexions, l'activité du disque et l'utilisation CPU/mémoire de PostgreSQL, de Kafka et des workers.

### Améliorations de la base de données

Une première approche consiste à augmenter les ressources de PostgreSQL et à utiliser un stockage plus performant, puis à dimensionner les pools de connexions en fonction de la capacité réelle de la base. Il faut éviter que l'ajout de réplicas applicatifs entraîne une multiplication excessive des connexions.

Une seconde amélioration consiste à regrouper plusieurs insertions en lots (*batching*), afin de réduire le nombre d'allers-retours SQL et de validations de transactions. Dans ce cas, les offsets Kafka ne doivent être validés qu'après la réussite de la transaction correspondante, en respectant l'ordre des offsets par partition. Il faut conserver l'idempotence sur les identifiants de commande.

Si la charge d'écriture continue de dépasser la capacité d'une instance, il est possible d'envisager la distribution des données entre plusieurs instances (sharding), par exemple selon l'identifiant client. Cette solution complexifie toutefois les transactions et les contraintes inter-instances ; producteurs et consommateurs doivent pouvoir retrouver la bonne instance pour une même commande. Des répliques PostgreSQL en lecture pourraient alléger d'éventuelles lectures analytiques, mais elles ne résoudraient pas directement la saturation en écriture de notre architecture.

### Autres limites

| Composant | Limite actuelle | Amélioration envisageable |
|---|---|---|
| Kafka | Un seul broker, six partitions | Plusieurs brokers, ajustement du nombre de partitions et facteur de réplication adapté |
| Producteur | Attente synchrone de la confirmation Kafka après l'insertion SQL | Dimensionnement horizontal, optimisation des publications et, si nécessaire, mécanisme d'outbox transactionnelle |
| Consommateur | Latence artificielle de 150 ms et un thread de consommation par Pod | Supprimer le délai en production, optimiser le traitement et augmenter le parallélisme en accord avec le partitionnement |
| Cluster | Tous les Pods se partagent les ressources d'un seul nœud Minikube | Cluster multinœud avec ressources, stockage et placement adaptés |

Kafka constitue notamment une limite potentielle en cas de multiplication des producteurs : partitions supplémentaires et brokers supplémentaires doivent être dimensionnés conjointement pour répartir la charge. La réplication des partitions apporterait en outre une tolérance aux pannes du broker, au prix d'un coût supplémentaire de stockage et de réplication.

Enfin, il existe une limite de fiabilité côté producteur : l'écriture de la commande et la publication Kafka sont deux opérations distinctes. Si la base valide l'insertion mais que la publication Kafka échoue, une commande peut rester en base sans événement publié. L'implémentation actuelle signale alors un échec au client, mais ne garantit pas la republication ultérieure.

Le pattern **transactional outbox** constituerait une amélioration : enregistrer la commande et son événement dans une table d'outbox au cours d'une même transaction PostgreSQL, puis confier l'envoi Kafka à un processus dédié. Ce processus peut réessayer les publications en cas d'indisponibilité du broker, tandis que le consommateur reste idempotent en cas de doublon. Une telle évolution nécessiterait de définir le moment auquel l'API confirme la commande : après persistance durable de la commande et de son événement dans l'outbox, ou seulement après publication effective si l'on souhaite préserver le contrat HTTP 201 actuel.

Ces évolutions ne sont pas implémentées dans le TP. La priorité serait d'abord de mesurer les ressources afin d'identifier le goulot d'étranglement réel, puis d'adapter le composant limitant. Les résultats de la partie 3 montrent que le partitionnement et l'autoscaling permettent de répartir le travail, mais qu'ils ne suppriment pas les limites des ressources partagées.
