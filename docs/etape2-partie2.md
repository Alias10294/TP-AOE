# Étape 2 — Partie 2 : déploiement sur Kubernetes

## 1. Objectif et architecture

Cette partie reprend les services Java validés localement dans la [partie 1](etape2-partie1.md) et les déploie sur le cluster Minikube dans un espace de noms dédié, `event-scale-tp`.

```mermaid
flowchart LR
    Client["Client HTTP"] -->|"kubectl port-forward"| S["Service order-producer"]
    subgraph NS["Namespace event-scale-tp"]
        S --> P["Deployment order-producer<br/>1 Pod"]
        P --> PG["PostgreSQL<br/>StatefulSet + PVC"]
        P --> K["Kafka KRaft<br/>StatefulSet + PVC"]
        K --> W["Deployment ledger-worker<br/>1 Pod"]
        W --> PG
        J["Job kafka-init"] --> K
    end
```

| Ressource | Fonction |
|---|---|
| Namespace `event-scale-tp` | Isole les composants du TP |
| ConfigMap `app-config` | Configuration commune des services |
| Secret `postgres-credentials` | Identifiants PostgreSQL générés localement |
| ConfigMap `postgres-schema` | Schéma SQL issu de `sql/01-schema.sql` |
| StatefulSet `postgres` + PVC | Base de données persistante (1 Gio demandé) |
| StatefulSet `kafka` + PVC | Broker/contrôleur Kafka KRaft mono-nœud (2 Gio demandés) |
| Job `kafka-init` | Création du topic à six partitions |
| Deployment `order-producer` | Producteur HTTP, un réplica |
| Deployment `ledger-worker` | Consommateur du groupe `ledger-workers`, un réplica |
| Service `order-producer` | Accès HTTP interne au cluster (ClusterIP) |

Les Services headless PostgreSQL et Kafka donnent aux StatefulSets une identité réseau stable. Le broker annonce le nom DNS de son Pod. Les images Java sont chargées dans le runtime de Minikube et utilisent `imagePullPolicy: Never`. Aucune authentification de registre n'est donc nécessaire au déploiement local.

Le worker reçoit le nom de son Pod via la Downward API (`metadata.name`). La latence est de 150 ms par défaut. Les paramètres du pool de connexions SQL sont limités à quatre connexions par instance pour préparer le passage à plusieurs réplicas.

Les manifests sont dans [`k8s/`](../k8s/).

> **Statut :** déploiement, flux de bout en bout et publication des deux images validés sur le poste du TP (26 décembre 2026, heure locale). Les captures présentent le test fonctionnel final après nettoyage des premières données de test.

## 2. Préparation de Minikube et des images

Toutes les commandes sont à exécuter dans Ubuntu/WSL, depuis la racine du dépôt. Si Docker est arrêté, le relancer avec `sudo systemctl start docker` avant la suite.

### 2.1. Arrêt de l'environnement Docker Compose et démarrage du cluster

```bash
cd ~/projects/tp-aoe
docker info
docker compose down

minikube start -p minikube
kubectl config use-context minikube
kubectl get nodes
kubectl get storageclass
```

![Nœud Minikube et StorageClass](screenshots/step_2/part_2/01-minikube-storage.png)

**Résultat :** le nœud `minikube` est `Ready`, avec Kubernetes v1.37.0. La StorageClass `standard` est disponible par défaut et utilise le provisioner `k8s.io/minikube-hostpath`. Sa politique de récupération est `Delete` ; la suppression volontaire des PVC est donc à éviter si les données doivent être conservées.

### 2.2. Construction et chargement des images Java

Les images issues de la partie 1, construites avec les Dockerfiles multi-stage par `docker compose up -d --build`, ont été réutilisées. Leur présence dans Docker peut être vérifiée avec :

```bash
docker image ls order-producer
docker image ls ledger-worker
```

Si une reconstruction est nécessaire, utiliser les commandes de build équivalentes :

```bash
docker build -t order-producer:0.1.0 ./order-producer
docker build -t ledger-worker:0.1.0 ./ledger-worker
```

Les images ont ensuite été chargées dans le runtime du cluster Minikube (depuis le Docker de WSL, sans utiliser `docker-env`) :

```bash
minikube -p minikube image load --daemon order-producer:0.1.0
minikube -p minikube image load --daemon ledger-worker:0.1.0
minikube -p minikube image ls | grep -E 'order-producer|ledger-worker'
```

![Images Java présentes dans Minikube](screenshots/step_2/part_2/02-images.png)

**Résultat :** les images `docker.io/library/order-producer:0.1.0` et `docker.io/library/ledger-worker:0.1.0` sont présentes dans Minikube. Les deux Deployments utilisent ces images locales sans téléchargement depuis GHCR.

## 3. Namespace, configuration et identifiants

```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmap.yaml

kubectl -n event-scale-tp create configmap postgres-schema \
  --from-file=01-schema.sql=sql/01-schema.sql \
  --dry-run=client -o yaml | kubectl apply -f -
```

Le Secret n'est **pas** versionné, car le dépôt est public. Le créer une seule fois avec un mot de passe aléatoire :

```bash
if ! kubectl -n event-scale-tp get secret postgres-credentials >/dev/null 2>&1; then
  kubectl -n event-scale-tp create secret generic postgres-credentials \
    --from-literal=POSTGRES_USER=orders \
    --from-literal=POSTGRES_PASSWORD="$(openssl rand -hex 24)"
fi

kubectl get namespace event-scale-tp
kubectl -n event-scale-tp get configmap,secret
```

![Namespace, ConfigMaps et Secret PostgreSQL](screenshots/step_2/part_2/03-namespace-config.png)

**Résultat :** le namespace `event-scale-tp` est `Active`. Les ConfigMaps `app-config` (7 clés) et `postgres-schema` (1 fichier) sont présentes, ainsi que le Secret `postgres-credentials` de type `Opaque` (2 clés). Le ConfigMap `kube-root-ca.crt` est créé par Kubernetes. La capture ne révèle aucune valeur du mot de passe.

Le schéma SQL initial est réutilisé sans duplication et le Secret n'est pas enregistré dans Git. Les identifiants doivent être conservés tant que le PVC PostgreSQL est utilisé, car le mot de passe n'est initialisé que lors de la création de la base.

## 4. Déploiement PostgreSQL et Kafka

Valider d'abord les manifests auprès de l'API Kubernetes (sans créer les ressources), puis les appliquer :

```bash
kubectl apply --dry-run=server -f k8s/postgres.yaml -f k8s/kafka.yaml \
  -f k8s/kafka-init.yaml -f k8s/order-producer.yaml -f k8s/ledger-worker.yaml

kubectl apply -f k8s/postgres.yaml -f k8s/kafka.yaml

kubectl -n event-scale-tp rollout status statefulset/postgres --timeout=300s
kubectl -n event-scale-tp rollout status statefulset/kafka --timeout=600s

kubectl -n event-scale-tp get statefulsets,pods,pvc,services
```

![StatefulSets, Pods, PVC et Services](screenshots/step_2/part_2/04-infrastructure.png)

**Résultat :**

| Composant | État observé |
|---|---|
| PostgreSQL | StatefulSet 1/1 ; Pod `postgres-0` Running |
| Kafka | StatefulSet 1/1 ; Pod `kafka-0` Running |
| PVC PostgreSQL | Bound, 1 Gi, ReadWriteOnce, StorageClass standard |
| PVC Kafka | Bound, 2 Gi, ReadWriteOnce, StorageClass standard |
| Service PostgreSQL | Headless, port 5432 |
| Service Kafka | Headless, ports 9092 et 9093 |

Les deux Pods d'infrastructure sont prêts et ne présentent aucun redémarrage. Kafka comporte un initContainer de préparation des droits du volume, une sonde de démarrage utilisant ses outils CLI et une sonde TCP de disponibilité. La capture a été réalisée après le déploiement des services Java et la réinitialisation des données de test ; elle présente également les Pods applicatifs et le Job terminé.

## 5. Création et vérification du topic

```bash
kubectl apply -f k8s/kafka-init.yaml
kubectl -n event-scale-tp wait --for=condition=complete job/kafka-init --timeout=300s
kubectl -n event-scale-tp logs job/kafka-init

kubectl -n event-scale-tp exec kafka-0 -c kafka -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --describe --topic orders.created
```

![Description du topic orders.created](screenshots/step_2/part_2/05-kafka-topic.png)

**Résultat :** le topic `orders.created` possède six partitions, numérotées de 0 à 5, avec un facteur de réplication de 1. Le broker 1 est leader et réplique synchronisée (ISR) de chacune des partitions. Le Pod `kafka-init-8pkgj` du Job est `Completed`, ce qui est normal pour une tâche ponctuelle.

Cette configuration est identique à celle utilisée sous Docker Compose et sera conservée pendant les essais de scalabilité.

## 6. Déploiement des services Java

Une fois PostgreSQL et Kafka disponibles et le topic créé :

```bash
kubectl apply -f k8s/order-producer.yaml -f k8s/ledger-worker.yaml

kubectl -n event-scale-tp rollout status deployment/order-producer --timeout=300s
kubectl -n event-scale-tp rollout status deployment/ledger-worker --timeout=300s

kubectl -n event-scale-tp get deployments,pods,services -o wide
```

![Deployments, Pods et Services Kubernetes](screenshots/step_2/part_2/06-deployments.png)

**Résultat :** les Deployments `order-producer` et `ledger-worker` ont chacun 1 réplica prêt, à jour et disponible, avec les images de version 0.1.0.

| Service | Pod du test final | État |
|---|---|---|
| Producteur | `order-producer-f7d876767-j8jvt` | Running (1/1) |
| Consommateur | `ledger-worker-7c56d4dd5d-bzgwj` | Running (1/1) |

Le Service `order-producer` est de type ClusterIP, à l'adresse interne `10.100.203.224:8080`. Aucun service n'est exposé publiquement. Le producteur dispose d'une sonde HTTP de santé. Le worker est une application non web : son statut Running seul ne suffirait pas à confirmer sa connexion à Kafka. Le traitement en base et les offsets du groupe (section 7) valident son fonctionnement effectif.

## 7. Test d'un flux HTTP de bout en bout

Les données des essais préliminaires ont été réinitialisées de façon contrôlée : arrêt des deux Deployments applicatifs, vidage des deux tables, suppression du groupe inactif et du topic, recréation du topic, puis redémarrage des Deployments à un réplica et reformation du groupe. Les volumes, le namespace, les configurations et le Secret ont été conservés. Les résultats suivants correspondent uniquement aux trois commandes du test final. Le Job a été relancé pour recréer le topic et les Pods Java ont obtenu de nouveaux noms.

### 7.1. Accéder au producteur

Dans un terminal WSL, démarrer le port-forward et laisser le terminal ouvert :

```bash
kubectl -n event-scale-tp port-forward service/order-producer 8080:8080
```

![Port-forward vers le service order-producer](screenshots/step_2/part_2/07-port-forward.png)

**Résultat :** le port-forward est actif sur les adresses de boucle locale IPv4 et IPv6, port 8080. Il suffit de laisser ce terminal ouvert pour accéder à l'API depuis un deuxième terminal. Aucun tunnel Minikube ni exposition externe n'est nécessaire.

### 7.2. Envoyer des commandes

Dans un **deuxième** terminal WSL :

```bash
curl -i http://localhost:8080/actuator/health

curl -i -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"k8s-client-01","amount":42.50}'

curl -i -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"k8s-client-02","amount":19.99}'

curl -i -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"k8s-client-03","amount":25.00}'
```

![Réponses HTTP de santé et de création des trois commandes](screenshots/step_2/part_2/08-http-orders.png)

**Résultat :** le point de contrôle de santé retourne HTTP 200 avec le statut `UP`. Les trois requêtes de création retournent HTTP 201 et les UUID suivants.

| Identifiant de commande | Client | Montant |
|---|---|---:|
| `c8a05b16-fc5e-4b58-b327-ca93d79ba87c` | k8s-client-01 | 42.50 |
| `acd6a700-7e9d-4b3e-8832-603da03f8430` | k8s-client-02 | 19.99 |
| `bb364699-70dd-4820-bb12-55000aaca349` | k8s-client-03 | 25.00 |

Ces réponses confirment l'accessibilité de l'API, la génération des identifiants, la persistance initiale et la confirmation de publication Kafka par le producteur.

### 7.3. Vérifier la persistance et l'instance de traitement

Toujours dans le deuxième terminal :

```bash
kubectl -n event-scale-tp exec postgres-0 -- sh -c \
  'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT * FROM orders;"'

kubectl -n event-scale-tp exec postgres-0 -- sh -c \
  'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT order_id, customer_id, amount, worker_id, kafka_partition, kafka_offset FROM ledger_entries;"'
```

![Tables orders et ledger_entries après les trois commandes](screenshots/step_2/part_2/09-database-tables.png)

**Résultat :** les deux tables contiennent exactement trois lignes. Les mêmes UUID, identifiants clients et montants se retrouvent dans les deux tables. Toutes les écritures sont associées au Pod `ledger-worker-7c56d4dd5d-bzgwj`, dont le nom a été injecté via la Downward API.

| Client | Montant | Partition Kafka | Offset du message |
|---|---:|---:|---:|
| k8s-client-01 | 42.50 | 2 | 0 |
| k8s-client-02 | 19.99 | 2 | 1 |
| k8s-client-03 | 25.00 | 4 | 0 |

Les deux premiers identifiants clients distincts ont été affectés à la même partition, ce qui est compatible avec le partitionnement par clé : des clés différentes peuvent avoir la même partition.

### 7.4. Vérification des offsets

```bash
kubectl -n event-scale-tp exec kafka-0 -c kafka -- \
  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --describe --group ledger-workers
```

![Offsets du groupe ledger-workers après traitement](screenshots/step_2/part_2/10-consumer-offsets.png)

| Partition | Current offset | Log-end offset | Lag |
|---:|---:|---:|---:|
| 0 | – | 0 | – |
| 1 | – | 0 | – |
| 2 | 2 | 2 | 0 |
| 3 | – | 0 | – |
| 4 | 1 | 1 | 0 |
| 5 | – | 0 | – |

**Résultat :** le même consumer ID est présent pour les six partitions et le lag est nul sur les deux partitions non vides. Les offsets validés (2 et 1) représentent la prochaine position de lecture ; les trois messages ont donc été consommés. Les autres partitions sont vides et ne disposent pas encore d'un offset validé.

Le flux HTTP → PostgreSQL → Kafka → ledger-worker → PostgreSQL est ainsi validé sur Kubernetes, avec un seul réplica de chaque service.

## 8. Commandes de build et de push des images (livrable du sujet)

Le chargement local avec `minikube image load` suffit pour les tests Kubernetes, sans compte de registre. Cependant, le sujet demande également de fournir les commandes de build et de push.

Les commandes de build figurent en section 2.2. Pour publier les images sur GitHub Container Registry, utiliser le compte GitHub du dépôt, un jeton d'accès personnel **classic** avec l'autorisation `write:packages` et une expiration appropriée. Les accès SSH utilisés pour `git push` ne se substituent pas à cette authentification.

Créer le jeton depuis les [paramètres GitHub](https://github.com/settings/tokens) puis, dans le terminal WSL, utiliser les commandes suivantes. Le jeton est lu sans affichage et n'est pas ajouté à l'historique du shell.

```bash
read -rsp 'Jeton GitHub Packages : ' GHCR_TOKEN
printf '\n'
printf '%s' "$GHCR_TOKEN" | docker login ghcr.io -u Alias10294 --password-stdin
unset GHCR_TOKEN
```

Après un login réussi :

```bash
docker tag order-producer:0.1.0 ghcr.io/alias10294/tp-aoe-order-producer:0.1.0
docker tag ledger-worker:0.1.0 ghcr.io/alias10294/tp-aoe-ledger-worker:0.1.0

docker push ghcr.io/alias10294/tp-aoe-order-producer:0.1.0
docker push ghcr.io/alias10294/tp-aoe-ledger-worker:0.1.0

docker logout ghcr.io
```

![Publication réussie des deux images sur GitHub Container Registry](screenshots/step_2/part_2/11-image-push.png)

**Résultat :** les images `ghcr.io/alias10294/tp-aoe-order-producer:0.1.0` et `ghcr.io/alias10294/tp-aoe-ledger-worker:0.1.0` ont été publiées avec succès. Les deux commandes affichent un digest SHA-256 qui identifie le manifeste publié. Lors de la reproduction de la capture, les couches étaient déjà présentes dans le registre (`Layer already exists`), ce qui est normal.

Après publication, il est possible de fermer la session du registre :

```bash
docker logout ghcr.io
```

Le déploiement local Minikube continue d'utiliser les images préalablement chargées ; il ne dépend donc pas de l'accès à GHCR. Les packages sont privés par défaut au premier push. Si le professeur doit pouvoir télécharger les images directement, leur visibilité ou leurs autorisations doivent être adaptées ; la visibilité publique du dépôt Git ne rend pas automatiquement les packages publics. Le jeton d'accès n'est pas inclus dans le compte rendu.

## 9. Bilan

| Exigence de la partie 2 | Résultat observé |
|---|---|
| Namespace dédié | `event-scale-tp`, Active |
| PostgreSQL et Kafka | StatefulSets 1/1 Ready, PVC Bound |
| Topic Kafka | 6 partitions, réplication 1 |
| Producteur et consommateur | 1 réplica disponible chacun |
| Test HTTP | HTTP 200 et trois réponses HTTP 201 |
| Vérification des deux tables | 3 commandes et 3 écritures correspondantes |
| Identification du Pod worker | Nom du Pod enregistré en base |
| Offsets Kafka | Lag nul pour les partitions utilisées |
| Publication des images | Deux images version 0.1.0 publiées sur GHCR |

La **partie 2 est validée**. Le déploiement fonctionne indépendamment de Docker Compose. Les ressources et les données de test restent disponibles dans le cluster Minikube. La configuration à un consommateur et six partitions constituera la référence pour les mesures de scalabilité de la partie 3.

## 10. Arrêt et reprise

Le port-forward est une commande interactive : pour l'arrêter, utiliser Ctrl+C dans son terminal.

Pour suspendre le cluster en conservant les ressources :

```bash
minikube stop -p minikube
```

Pour reprendre :

```bash
minikube start -p minikube
kubectl config use-context minikube
kubectl -n event-scale-tp get pods,pvc
kubectl -n event-scale-tp port-forward service/order-producer 8080:8080
```

Ne pas utiliser `minikube delete` ni supprimer le namespace ou ses PVC si les données doivent être conservées. Les volumes Kubernetes sont indépendants des volumes Docker Compose : les commandes créées lors de la partie 1 ne sont pas automatiquement transférées sur le cluster.

## 11. Diagnostic en cas de problème

```bash
kubectl -n event-scale-tp get pods,pvc
kubectl -n event-scale-tp get events --sort-by=.lastTimestamp
kubectl -n event-scale-tp describe pod postgres-0
kubectl -n event-scale-tp describe pod kafka-0
kubectl -n event-scale-tp logs postgres-0 --tail=50
kubectl -n event-scale-tp logs kafka-0 -c kafka --tail=50
kubectl -n event-scale-tp logs kafka-0 -c volume-permissions
kubectl -n event-scale-tp logs job/kafka-init --tail=50
kubectl -n event-scale-tp logs deployment/order-producer --tail=50
kubectl -n event-scale-tp logs deployment/ledger-worker --tail=50
```

N'exécuter que les diagnostics concernant les ressources effectivement créées. En cas de `ErrImageNeverPull`, vérifier les images avec `minikube image ls -p minikube`, puis charger l'image manquante. En cas de PVC `Pending`, vérifier la StorageClass et les événements de la ressource.

En cas d'erreur lors d'un démarrage, ne pas supprimer le cluster, les PVC ou le Secret pour recommencer sans avoir identifié la cause.

## Références techniques

- [Minikube — chargement des images](https://minikube.sigs.k8s.io/docs/commands/image/)
- [Kubernetes — StatefulSets](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/)
- [Kubernetes — port-forward](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_port-forward/)
- [GitHub — registre de conteneurs](https://docs.github.com/fr/packages/working-with-a-github-packages-registry/working-with-the-container-registry)
