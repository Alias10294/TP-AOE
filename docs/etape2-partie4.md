# Étape 2 — Partie 4 : questions de réflexion

## 1. Partitionnement et ordre

> Pourquoi utilise-t-on l'identifiant client comme clé Kafka plutôt que de laisser le partitionnement aléatoire ? Quelle garantie d'ordre obtient-on, et quelle en est la limite ?

L'identifiant client permet de diriger les commandes d'un même client vers la même partition, tant que le partitionnement reste inchangé. Le producteur utilise donc `customerId` comme clé Kafka dans [OrderService.java](../order-producer/src/main/java/fr/aoe/producer/OrderService.java).

```java
kafka.send(topic, order.customerId(), payload)
```

Kafka garantit l'ordre des messages au sein d'une partition. Comme notre consommateur traite les événements séquentiellement, les commandes d'un même client sont traitées dans l'ordre de leur inscription dans le log Kafka. Une répartition aléatoire pourrait au contraire les envoyer vers plusieurs partitions et les faire traiter simultanément.

Cette garantie reste locale à la partition : il n'existe pas d'ordre global entre les partitions ni de garantie sur l'ordre chronologique de requêtes HTTP concurrentes. De plus, augmenter le nombre de partitions peut modifier l'affectation d'une clé. Enfin, un client très actif peut déséquilibrer la charge, puisqu'il reste associé à une seule partition.

## 2. Idempotence et fiabilité

> Que se passe-t-il si un pod ledger-worker s'arrête brutalement après avoir écrit en base mais avant d'avoir committé son offset Kafka ? Comment votre conception gère-t-elle ce cas ?

L'écriture existe en base, mais l'offset n'a pas été validé. Après réaffectation de la partition, le consommateur qui reprend le traitement peut recevoir à nouveau le même événement. C'est le principe de la consommation *at least once*.

L'auto-commit est désactivé et [LedgerListener.java](../ledger-worker/src/main/java/fr/aoe/worker/LedgerListener.java) n'acquitte l'événement qu'après le succès de la transaction SQL. La clé primaire de `ledger_entries` est `order_id`. L'insertion réalisée dans [LedgerRepository.java](../ledger-worker/src/main/java/fr/aoe/worker/LedgerRepository.java) contient :

```sql
ON CONFLICT (order_id) DO NOTHING
```

Lors du second traitement, la ligne existe déjà : elle n'est ni dupliquée ni modifiée, mais l'offset peut être validé. Si la première transaction avait échoué avant son commit, la reprise pourrait au contraire réaliser l'insertion.

Le [test d'intégration de la partie 1](etape2-partie1.md) a confirmé ce comportement en republiant volontairement un doublon : les écritures restent inchangées et le lag revient à zéro. Le test ne simule pas directement l'arrêt brutal du Pod.

L'effet en base est donc idempotent pour un identifiant de commande donné. Cela ne constitue pas une garantie *exactly once* globale : les transactions PostgreSQL et les commits Kafka restent indépendants.

## 3. Scalabilité et partitions

> Pourquoi passer de 6 à 8 réplicas de ledger-worker n'augmente-t-il pas le parallélisme sur un topic à 6 partitions ? Quelle modification faudrait-il apporter pour permettre davantage de consommateurs actifs simultanément ?

Dans un même consumer group, une partition ne peut être attribuée qu'à un seul consommateur à la fois. Avec six partitions et un consommateur par Pod, seuls six workers peuvent être actifs simultanément.

Les mesures de la [partie 3](etape2-partie3.md) illustrent directement cette limite :

| Réplicas | Consommateurs actifs | Débit de résorption (msg/s) |
|---:|---:|---:|
| 1 | 1 | 5,92 |
| 3 | 3 | 16,85 |
| 6 | 6 | 29,63 |
| 8 | 6 | 29,02 |

![Deux membres sans partition dans un groupe de huit consommateurs](screenshots/step_2/part_3/05-partition-assignment.png)

Pour exploiter huit consommateurs, il faudrait porter le nombre de partitions à au moins huit, par exemple avec `kafka-topics.sh --alter --topic orders.created --partitions 8`, puis adapter la configuration du topic, le benchmark et le maximum de réplicas de KEDA. Cette modification n'a pas été réalisée afin de conserver les six partitions imposées par le TP.

Une telle augmentation doit être maîtrisée pour préserver l'ordre par client, car le changement du nombre de partitions peut modifier la partition calculée pour une clé. Elle ne garantit pas non plus un gain proportionnel si d'autres ressources sont déjà saturées.

## 4. Limites de l'architecture

> Dans cette architecture, quel composant risque de devenir le goulot d'étranglement si l'on augmente fortement le nombre de producteurs et de consommateurs ? Quelle amélioration proposer pour l'alléger ?

PostgreSQL est un candidat important puisque tous les producteurs et consommateurs utilisent la même instance. Une commande nécessite au moins une insertion dans `orders` puis une autre dans `ledger_entries`, chacune avec sa transaction. L'augmentation du nombre de réplicas peut donc saturer les connexions SQL ou les capacités CPU et de stockage de la base.

On pourrait dimensionner les ressources et les pools de connexions, puis effectuer des insertions par lots pour réduire le coût des transactions. Dans ce dernier cas, les offsets devraient toujours être validés après la persistance du lot, en conservant l'idempotence. Si ces mesures deviennent insuffisantes, une distribution des données selon l'identifiant client pourrait être envisagée. Le broker Kafka unique constitue lui aussi une limite potentielle : plusieurs brokers permettraient de répartir la charge et la réplication améliorerait la tolérance aux pannes.

Le débit de résorption observé avec six workers reste inférieur au débit idéal de 40 msg/s. Cela ne prouve pas une saturation de PostgreSQL : il faudrait mesurer les ressources et les temps de transaction pour identifier le goulot réel.

Enfin, le producteur réalise l'insertion SQL avant la publication Kafka. Si celle-ci échoue, la commande peut rester en base sans événement publié. Le pattern *transactional outbox* permettrait d'enregistrer la commande et l'événement à publier dans une même transaction SQL, puis de réessayer la publication indépendamment. Ces améliorations ne sont pas implémentées dans le TP.
