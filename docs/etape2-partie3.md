# Étape 2 — Partie 3 : démonstration et analyse de la scalabilité

## 1. Objectif et protocole expérimental

Cette partie reprend l'architecture déployée dans la [partie 2](etape2-partie2.md) afin de mesurer l'effet de la mise à l'échelle horizontale de `ledger-worker` sur le débit de consommation de Kafka et sur le retard du groupe de consommateurs (*consumer lag*). Elle met également en évidence la limite de parallélisme imposée par le partitionnement du topic.

Les expériences sont réalisées le 26 décembre 2026 sur le même cluster Minikube, dans le namespace `event-scale-tp`, sans modification des services Java ni reconstruction de leurs images.

| Paramètre | Valeur |
|---|---|
| Producteur `order-producer` | 1 réplica |
| Topic Kafka | `orders.created` |
| Groupe de consommateurs | `ledger-workers` |
| Nombre de partitions | 6 |
| Facteur de réplication Kafka | 1 (mono-broker) |
| Latence artificielle par événement | 150 ms |
| Concurrence Kafka par worker | 1 consommateur |
| Nombre de commandes par expérience | 1 800 |
| Parallélisme du générateur HTTP | 16 |
| Réplicas testés manuellement | 1, 3, 6 et 8 |

Le [script de benchmark](../scripts/benchmark_k8s.py) envoie les commandes via l'API HTTP, interroge le groupe Kafka et contrôle les écritures PostgreSQL. Il utilise la bibliothèque standard de Python, `kubectl` et les outils présents dans les conteneurs. Les [tests unitaires du script](../scripts/test_benchmark_k8s.py) permettent notamment de vérifier le calcul des métriques et l'interprétation des offsets.

Les commandes sont réparties entre 36 identifiants clients, choisis à l'aide du partitionneur Kafka pour équilibrer la charge entre les six partitions. Un préfixe unique permet d'isoler chaque expérience en base sans supprimer les données des parties précédentes.

Chaque rafale démarre avec un groupe stable et un lag nul. Le nombre de réplicas est fixé avant l'envoi, sauf pour les deux expériences de redimensionnement sous charge. Le résultat `PASS` confirme la réception des 1 800 réponses HTTP 201, la publication et la consommation de 1 800 événements, le retour à un lag nul et la présence de 1 800 nouvelles lignes dans chacune des tables `orders` et `ledger_entries` pour la série.

### Préparation de l'environnement

Depuis la racine du dépôt, sous WSL, reprendre le cluster de la partie 2. Si celui-ci est arrêté, utiliser `minikube start -p minikube`.

```bash
kubectl config use-context minikube
kubectl -n event-scale-tp get deployments,pods,pvc
kubectl -n event-scale-tp get configmap app-config -o jsonpath='{.data.WORKER_DELAY_MS}'; echo
kubectl -n event-scale-tp get hpa
python3 scripts/test_benchmark_k8s.py
```

Le délai attendu est de 150 ms et aucun HPA ne doit piloter `ledger-worker` pendant les mesures manuelles. Les services doivent être disponibles.

Dans un terminal dédié, ouvrir le port-forward et le conserver pendant les expériences :

```bash
kubectl -n event-scale-tp port-forward service/order-producer 8080:8080
```

Dans le terminal de travail :

```bash
curl -sS http://localhost:8080/actuator/health; echo
```

## 2. Création d'un backlog et montée en charge horizontale

Pour les quatre configurations, la génération en rafale utilise les mêmes paramètres. Le script change lui-même le nombre de réplicas, attend la stabilisation du groupe puis envoie les commandes. Les expériences sont exécutées successivement.

### 2.1. Un réplica

```bash
python3 scripts/benchmark_k8s.py burst --replicas 1
```

![Rafale de 1 800 commandes avec un réplica](screenshots/step_2/part_3/01-burst-r1.png)

Les 1 800 commandes sont envoyées en 20,90 s, soit un débit entrant de 86,13 msg/s. Ce débit est très supérieur à la capacité d'un worker, ce qui entraîne un lag maximal observé de 1 702 messages.

Une fois la génération terminée, le retard diminue progressivement jusqu'à zéro. Le débit mesuré pendant la résorption est de 5,92 msg/s et la durée totale de traitement observée est de 310,17 s (5 min 10 s). Cette mesure constitue la référence des expériences suivantes.

Le seul consommateur possède les six partitions et traite les 1 800 écritures. Chaque partition contient exactement 300 nouveaux messages.

### 2.2. Trois réplicas

```bash
python3 scripts/benchmark_k8s.py burst --replicas 3
```

![Rafale avec trois réplicas de ledger-worker](screenshots/step_2/part_3/02-burst-r3.png)

Le nombre de consommateurs actifs passe à trois. Kafka affecte deux partitions à chacun d'entre eux. Le regroupement des écritures SQL par `worker_id` confirme que chaque Pod traite exactement 600 commandes.

Le débit de résorption atteint 16,85 msg/s, soit environ 2,85 fois celui d'un seul worker. La durée totale est réduite à 109,29 s et le lag revient à zéro.

### 2.3. Six réplicas

```bash
python3 scripts/benchmark_k8s.py burst --replicas 6
```

![Rafale avec six réplicas de ledger-worker](screenshots/step_2/part_3/03-burst-r6.png)

Le groupe comprend désormais six consommateurs actifs, chacun responsable d'une seule partition. Les résultats SQL montrent 300 écritures par worker et par partition.

La durée totale passe à 60,44 s et le débit de résorption à 29,63 msg/s, soit environ cinq fois la référence à un seul réplica. Les six partitions sont exploitées en parallèle.

### 2.4. Huit réplicas : plafond de parallélisme

```bash
python3 scripts/benchmark_k8s.py burst --replicas 8
```

![Rafale avec huit réplicas de ledger-worker](screenshots/step_2/part_3/04-burst-r8.png)

L'expérience se termine après 59,90 s, avec un débit de résorption de 29,02 msg/s. Seuls six workers ont produit des écritures SQL, à raison de 300 chacun, alors que huit Pods sont prêts.

L'affectation effective des partitions est contrôlée avec les commandes suivantes :

```bash
kubectl -n event-scale-tp get pods -l app=ledger-worker

kubectl -n event-scale-tp exec kafka-0 -c kafka -- \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 \
  --describe --group ledger-workers \
  --members --verbose
```

![Huit Pods prêts, six consommateurs affectés et deux sans partition](screenshots/step_2/part_3/05-partition-assignment.png)

Parmi les huit membres du groupe, six ont une partition et deux ont une affectation vide (`#PARTITIONS = 0`). Un membre sans partition ne peut pas traiter d'événements de ce topic, même lorsque son Pod est opérationnel.

Dans un même groupe de consommateurs Kafka, une partition ne peut être affectée qu'à un seul consommateur à la fois. Avec six partitions et un consommateur par Pod, le parallélisme est donc limité à six workers actifs. Le passage de six à huit réplicas ne procure pas d'accélération significative dans cette expérience : il mobilise deux Pods supplémentaires sans augmenter le nombre de partitions traitées simultanément.

## 3. Analyse comparative de la montée en charge

### Débit idéal et débit observé

À partir du délai artificiel de 150 ms, le débit maximal idéal d'un worker est :

```text
1 / 0,150 ≈ 6,67 messages/s
```

En supposant une répartition équilibrée et en négligeant tous les autres coûts, le débit idéal du groupe est le produit de ce débit par le nombre de consommateurs actifs, lui-même borné par le nombre de partitions.

| Réplicas | Consommateurs actifs | Débit idéal (msg/s) | Débit de résorption mesuré (msg/s) | Accélération mesurée |
|---:|---:|---:|---:|---:|
| 1 | 1 | 6,67 | 5,92 | ×1,00 |
| 3 | 3 | 20,00 | 16,85 | ×2,85 |
| 6 | 6 | 40,00 | 29,63 | ×5,00 |
| 8 | 6 | 40,00 | 29,02 | ×4,90 |

Les accélérations sont calculées à partir du débit de résorption à un réplica (5,92 msg/s). Le débit augmente nettement jusqu'à six consommateurs, mais la croissance n'est pas parfaitement linéaire : les opérations SQL, le traitement applicatif, les communications avec Kafka et le partage des ressources du nœud Minikube s'ajoutent à la latence artificielle. Les mesures ne permettent pas d'identifier à elles seules la part de chacun de ces surcoûts.

Le débit entrant des quatre rafales varie entre 86,13 et 109,10 msg/s. Il dépasse dans tous les cas le débit de consommation, de sorte que le producteur peut effectivement créer un backlog même avec six consommateurs actifs.

## 4. Redimensionnement à la baisse sous charge

```bash
python3 scripts/benchmark_k8s.py scale-down
```

Contrairement aux rafales précédentes, cette expérience génère une charge continue de 20 commandes par seconde pendant environ 90 s, soit 1 800 commandes au total. Elle débute avec huit réplicas (six consommateurs actifs) et déclenche un passage à un seul réplica après environ 30 s, sans interrompre le générateur.

![Évolution du lag pendant le scale-down de huit à un réplica](screenshots/step_2/part_3/06-scale-down.png)

| Temps depuis le début | Phase | Réplicas prêts | Lag observé |
|---:|---|---:|---:|
| 5,1 s | Avant scale-down | 8 | 5 |
| 25,1 s | Avant scale-down | 8 | 6 |
| 36,8 s | Après scale-down | 1 | 81 |
| 56,6 s | Après scale-down | 1 | 353 |
| 86,1 s | Après scale-down | 1 | 763 |
| 95,9 s | Résorption | 1 | 797 |
| 230,2 s | Fin de la résorption | 1 | 0 |

La demande de scale-down est effectuée à 30,5 s. Avant cette opération, les six consommateurs actifs absorbent presque immédiatement la charge entrante : le lag maximal observé n'est que de 6 messages.

Après la réduction, Kafka réaffecte les partitions au consommateur restant. Un seul worker ne peut plus absorber les 20 msg/s entrants. Le lag augmente ainsi de 81 à 763 messages entre les relevés à 36,8 s et à 86,1 s, soit environ 13,8 messages/s supplémentaires. Cette progression est cohérente avec l'écart entre le débit entrant de 20 msg/s et la capacité mesurée d'un worker, proche de 6 msg/s.

Après la fin des envois, le lag maximal observé atteint 797 messages, puis diminue jusqu'à zéro. Le pic réel entre deux relevés peut être légèrement supérieur.

![Résultat du scale-down, écritures SQL et réaffectation finale des six partitions](screenshots/step_2/part_3/07-scale-down-result.png)

La génération dure 89,98 s et la totalité des commandes est traitée au premier relevé final, à 230,21 s. Le débit de résorption est de 5,93 msg/s, très proche des 5,92 msg/s obtenus lors de la première expérience. Le temps de résorption après l'envoi est de 140,23 s.

Cinq workers traitent chacun 102 ou 103 commandes, et le worker conservé en traite 1 288 sur l'ensemble de la série. La répartition devient donc volontairement déséquilibrée au cours de l'expérience. Le membre restant possède finalement les six partitions. Les deux tables contiennent les 1 800 lignes attendues pour cette série, ce qui confirme que la réduction du nombre de réplicas n'a pas entraîné de perte d'écritures observable lors de ce test.

## 5. Autoscaling piloté par le lag Kafka (partie avancée)

### 5.1. Installation de KEDA

KEDA (*Kubernetes Event-driven Autoscaling*) est installé après les expériences manuelles afin de piloter le dimensionnement du déploiement en fonction du lag Kafka et non plus d'un nombre de réplicas imposé manuellement.

La version 2.21.2 est déployée à l'aide du manifeste officiel, sans recours à Helm :

```bash
kubectl apply --server-side -f \
  https://github.com/kedacore/keda/releases/download/v2.21.2/keda-2.21.2.yaml

kubectl -n keda wait --for=condition=Available \
  deployment --all --timeout=300s

kubectl -n keda get deployments,pods
```

![Installation de KEDA : les trois déploiements sont disponibles](screenshots/step_2/part_3/09-keda-installation.png)

Les déploiements de l'opérateur, du serveur de métriques et du webhook d'admission sont tous disponibles. L'opérateur a redémarré une fois lors de l'installation, mais les trois Pods sont prêts au moment du contrôle.

La [matrice de compatibilité de KEDA 2.21](https://keda.sh/docs/2.21/operate/cluster/) indique des tests officiels avec Kubernetes 1.34 à 1.36. L'expérience aboutit néanmoins sur le cluster Kubernetes 1.37 du TP ; cette réussite locale ne constitue pas une garantie générale de compatibilité.

### 5.2. Configuration du ScaledObject

Le manifeste [keda-ledger-worker.yaml](../k8s/optional/keda-ledger-worker.yaml) est séparé des manifests obligatoires de la partie 2 afin de laisser l'autoscaling facultatif.

| Paramètre | Valeur | Justification |
|---|---|---|
| Déploiement cible | `ledger-worker` | Seul le traitement des événements est redimensionné |
| Scaler | Kafka | Utilisation du retard du groupe `ledger-workers` |
| Topic | `orders.created` | Mesure du backlog à traiter |
| Seuil `lagThreshold` | 150 | Environ 22,5 s de traitement idéal par worker |
| Minimum de réplicas | 1 | Maintien d'un consommateur disponible en permanence |
| Maximum de réplicas | 6 | Correspond au nombre de partitions |
| `allowIdleConsumers` | `false` | Évite les consommateurs excédentaires |
| `offsetResetPolicy` | `earliest` | Politique de référence si le groupe n'a pas d'offset |
| `pollingInterval` | 5 s | Fréquence configurée pour les contrôles KEDA |
| Stabilisation à la baisse du HPA | 30 s | Limite les réductions trop rapides |

Le nombre cible dépend approximativement du rapport entre le lag global et le seuil de 150 messages par réplica, arrondi à l'entier supérieur et borné entre 1 et 6. Le HPA applique toutefois ses propres règles de décision, de stabilisation et de vitesse de redimensionnement.

Après le scale-down manuel, le groupe est déjà revenu à un réplica et à un lag nul. L'autoscaling est activé avec :

```bash
kubectl apply -f k8s/optional/keda-ledger-worker.yaml

kubectl -n event-scale-tp wait --for=condition=Ready \
  scaledobject/ledger-worker-lag --timeout=120s

kubectl -n event-scale-tp get scaledobject,hpa
```

![ScaledObject prêt et HPA créé, avec un objectif de 150 messages par réplica](screenshots/step_2/part_3/10-keda-configuration.png)

Le ScaledObject est prêt (`READY=True`) et le HPA créé automatiquement indique une métrique initiale de 0/150, avec un réplica. L'état `ACTIVE=False` est normal en l'absence de backlog.

Un avertissement signale que `pollingInterval` ne pilote pas directement la fréquence de redimensionnement lorsque le minimum est de 1, sans `idleReplicaCount` ni mise en cache des métriques. Dans cette configuration, il sert notamment aux actualisations d'état de KEDA ; le HPA possède sa propre boucle de contrôle. Cet avertissement n'empêche ni la création du ScaledObject ni l'expérience.

Références : [installation de KEDA](https://keda.sh/docs/2.21/deploy/), [scaler Kafka](https://keda.sh/docs/2.21/scalers/apache-kafka/) et [spécification ScaledObject](https://keda.sh/docs/2.21/reference/scaledobject-spec/).

### 5.3. Expérience de montée et de descente automatiques

Pour suivre le HPA dans un terminal séparé :

```bash
kubectl -n event-scale-tp get hpa -w
```

Dans le terminal de travail, lancer une nouvelle rafale de 1 800 commandes :

```bash
python3 scripts/benchmark_k8s.py autoscale
```

![Évolution automatique du nombre de réplicas selon le lag, relevée par le benchmark](screenshots/step_2/part_3/11-keda-autoscaling.png)

| Temps depuis le début | Lag observé | Réplicas prêts/désirés |
|---:|---:|---:|
| 9,6 s | 1 010 | 1/1 |
| 22,6 s | 1 676 | 5/5 |
| 36,1 s | 1 597 | 6/6 |
| 55,8 s | 1 043 | 6/6 |
| 85,1 s | 67 | 6/6 |
| 95,0 s | 0 | 3/3 |
| Après stabilisation | 0 | 1/1 |

La rafale est envoyée en 13,38 s, avec un débit entrant de 134,52 msg/s. Au départ, le seul consommateur ne peut absorber ce débit et le lag monte rapidement. KEDA et le HPA augmentent automatiquement le nombre de Pods : cinq sont prêts au relevé de 22,6 s, puis six à 36,1 s.

Le lag diminue ensuite jusqu'à zéro. Une fois la charge traitée, le nombre de réplicas baisse à trois puis revient à un seul. Le script attend cette stabilisation finale avant d'afficher `PASS`.

![Résultat de l'autoscaling : 1 800 commandes traitées, retour à un consommateur](screenshots/step_2/part_3/12-keda-result.png)

Le temps total de traitement observé est de 94,96 s, contre 310,17 s à un réplica fixe et 60,44 s à six réplicas fixes. KEDA réduit ainsi la durée observée d'environ 69 % par rapport à un réplica permanent (accélération d'environ ×3,27), sans conserver six workers en permanence. En revanche, il est plus lent que le cas à six réplicas préalablement disponibles : le temps de réaction du HPA, le démarrage des Pods et la réaffectation des partitions expliquent notamment cet écart. Le temps de retour final à un réplica est attendu par le script mais n'est pas inclus dans les 94,96 s.

Les six workers ont participé au traitement (entre 233 et 478 écritures chacun). Cette différence s'explique par la variation du nombre de consommateurs au cours de la série. La répartition des messages par partition reste équilibrée avec 300 messages chacune, et les 1 800 lignes sont présentes dans les deux tables.

## 6. Synthèse des mesures

```bash
python3 scripts/benchmark_k8s.py report
```

![Comparatif final des six expériences](screenshots/step_2/part_3/08-comparison.png)

Les mesures ci-dessous sont celles relevées lors des six expériences, et non les débits idéaux précédemment calculés. Toutes se terminent avec un lag nul et les vérifications SQL validées.

| Scénario | Réplicas début/fin | Consommateurs actifs max. | Envoi (s) | Débit entrant (msg/s) | Lag max. observé | Traitement total (s) | Résorption (s) | Débit effectif (msg/s) | Débit de résorption (msg/s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Rafale 1 | 1/1 | 1 | 20,90 | 86,13 | 1 702 | 310,17 | 289,27 | 5,80 | 5,92 |
| Rafale 3 | 3/3 | 3 | 17,68 | 101,79 | 1 470 | 109,29 | 91,61 | 16,47 | 16,85 |
| Rafale 6 | 6/6 | 6 | 17,60 | 102,30 | 1 144 | 60,44 | 42,85 | 29,78 | 29,63 |
| Rafale 8 | 8/8 | 6 | 16,50 | 109,10 | 1 121 | 59,90 | 43,40 | 30,05 | 29,02 |
| Scale-down | 8/1 | 6 | 89,98 | 20,00 | 797 | 230,21 | 140,23 | 7,82 | 5,93 |
| KEDA | 1/1 | 6 | 13,38 | 134,52 | 1 676 | 94,96 | 81,58 | 18,96 | 23,17 |

Le scale-down est un scénario à débit entrant volontairement limité et non une rafale ; sa durée totale ne doit donc pas être comparée directement à celle des quatre rafales manuelles comme une mesure de capacité maximale.

### Métriques et données brutes

- **Lag global :** somme des différences entre les offsets de fin de log et les offsets validés sur les six partitions. Un offset non renseigné est estimé à zéro uniquement pour une partition initialement vide ; ce cas est signalé dans le CSV.
- **Débit entrant :** nombre de réponses HTTP 201 divisé par la durée de génération.
- **Débit effectif :** nombre de commandes divisé par le temps entre le début de la génération et le premier relevé confirmant le traitement complet.
- **Temps de résorption :** durée totale moins durée d'envoi.
- **Débit de résorption :** progression des offsets validés par seconde entre le premier relevé post-envoi avec un lag positif et le relevé final. Il ne correspond pas nécessairement au débit instantané maximal.

Le [comparatif automatique](results/step_2/part_3/comparison.md) et les [résultats bruts](results/step_2/part_3/) sont conservés dans le dépôt. Chaque série possède notamment les fichiers suivants :

| Fichier | Contenu |
|---|---|
| `lag.csv` | Évolution temporelle du lag global et par partition, offsets, réponses HTTP 201 et réplicas |
| `summary.json` | Métriques et résultat de la série |
| `workers.txt` | Répartition des écritures SQL par worker |
| `partitions.txt` | Répartition des écritures SQL par partition |
| `members-before.txt`, `members-after.txt` | Affectations Kafka avant et après l'expérience |
| `pods-before.txt`, `pods-after.txt` | État des Pods avant et après l'expérience |
| `offsets-final.txt` | Offsets finaux du groupe |

Les relevés du CLI Kafka, de Kubernetes et du générateur HTTP ne sont pas atomiques : un décalage ponctuel entre les compteurs est donc possible. Les appels au CLI allongent également les intervalles réels entre relevés. Le lag maximal observé est une borne inférieure du pic réel et la fin effective de traitement peut précéder légèrement le relevé final. Les mesures proviennent d'une série par scénario sur un environnement local mono-nœud : elles mettent en évidence les tendances, mais ne permettent pas une analyse statistique de performances en production.

## 7. Conclusion

Les expérimentations valident les mécanismes de scalabilité de l'architecture événementielle :

- une rafale de commandes crée un backlog lorsqu'elle dépasse la capacité de traitement du groupe ;
- l'ajout de workers améliore la consommation parallèle tant qu'il existe des partitions disponibles ;
- à six partitions, huit réplicas n'apportent pas d'amélioration notable par rapport à six, puisque deux consommateurs restent sans partition ;
- lors d'un scale-down sous charge, le rebalance réaffecte les partitions, mais la réduction de capacité entraîne une nouvelle accumulation du lag ;
- KEDA adapte automatiquement le nombre de réplicas au backlog et réduit l'utilisation de ressources lorsque la charge est résorbée.

Les six expériences ont réussi : 1 800 commandes et 1 800 écritures ont été vérifiées par série, soit 10 800 commandes et 10 800 écritures au total pour cette partie, sans divergence observée lors des contrôles. La partie avancée a également validé un retour automatique à un réplica après absorption de la charge.

### Retour à la configuration manuelle et arrêt (facultatif)

Pour désactiver l'autoscaling sans supprimer les données :

```bash
kubectl delete -f k8s/optional/keda-ledger-worker.yaml
kubectl -n event-scale-tp get hpa
# Une fois le HPA supprimé :
kubectl -n event-scale-tp scale deployment/ledger-worker --replicas=1
kubectl -n event-scale-tp rollout status deployment/ledger-worker --timeout=300s
```

Arrêter ensuite le suivi du HPA et le port-forward avec Ctrl+C dans leurs terminaux respectifs. Le cluster peut être arrêté avec `minikube stop -p minikube` sans supprimer ses volumes persistants. Ne pas supprimer le namespace, les PVC, le profil Minikube ou le topic Kafka pour une simple pause.
