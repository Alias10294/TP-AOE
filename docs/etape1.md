# Étape 1 — Manipulations Kubernetes
## Gestion de Minikube
### 1. Vérifier que Minikube pointe vers le moteur Docker

Les commandes suivantes permettent de vérifier le driver
utilisé par Minikube ainsi que son fonctionnement avec Docker :

```bash
minikube profile list
docker ps
kubectl get nodes -o wide
```

Le profil actif `minikube` utilise Docker comme driver et
comme runtime de conteneurs. La commande `docker ps` confirme
la présence d'un conteneur nommé `minikube` en cours
d'exécution. Enfin, le nœud Kubernetes est dans l'état `Ready`.

Minikube utilise donc correctement le moteur Docker.

![Vérification du moteur Docker](screenshots/step_1/01-docker-driver.png)

### 2. Afficher le statut de Minikube

```bash
minikube status
```

Cette commande permet de vérifier l'état des principaux
composants du cluster Minikube : l'hôte, le kubelet,
le serveur API et la configuration de kubectl.

Les composants sont en cours d'exécution et la configuration
de kubectl est opérationnelle.

![Statut de Minikube](screenshots/step_1/02-minikube-status.png)

### 3. Quels sont les addons actuellement installés ?

```bash
minikube addons list
```

Deux addons sont actuellement activés :

- `default-storageclass` : définit la classe de stockage
  utilisée par défaut dans le cluster.
- `storage-provisioner` : permet le provisionnement dynamique
  de volumes persistants pour les applications.

![Liste des addons Minikube](screenshots/step_1/03-minikube-addons.png)

### 4. Installer un addon intéressant et justifier ce choix

L'addon `metrics-server` a été choisi afin de pouvoir
observer la consommation de CPU et de mémoire des nœuds
et des pods Kubernetes.

```bash
minikube addons enable metrics-server
minikube addons list | grep metrics-server
kubectl top nodes
kubectl top pods -A
```

Cet addon sera particulièrement utile lors de la seconde
partie du TP, consacrée à la scalabilité, pour observer
l'évolution de la consommation des ressources en fonction
du nombre de réplicas des services.

Après l'initialisation du Metrics Server, les métriques
du nœud et des différents pods sont accessibles.

![Installation et test de Metrics Server](screenshots/step_1/04-metrics-server.png)

### 5. Lister les profils actifs et leurs caractéristiques

```bash
minikube profile list
kubectl config current-context
```

Deux profils sont présents dans notre environnement :

| Profil | Driver | Runtime | Kubernetes | Nœuds | Statut |
|---|---|---|---|---|---|
| minikube | Docker | Docker | v1.37.0 | 1 | OK |
| knative | Docker | containerd | v1.32.0 | 1 | Stopped |

Le profil `minikube` est actuellement actif et correspond
également au contexte Kubernetes sélectionné.

![Liste des profils Minikube](screenshots/step_1/05-minikube-profiles.png)

### 6. Comment créer un nouveau profil ? Que représente un profil ?

Un profil Minikube représente une instance indépendante
d'un cluster Kubernetes, possédant sa propre configuration,
ses nœuds, ses ressources et sa version de Kubernetes.

```bash
minikube stop -p minikube
minikube start -p tp-test --driver=docker --container-runtime=docker --cpus=2 --memory=2500
minikube profile list
kubectl --context tp-test get nodes
```

Le profil `tp-test` a été créé avec deux processeurs logiques
et 2500 Mo de mémoire. Il possède un nœud opérationnel et
constitue un environnement indépendant des profils
`minikube` et `knative`.

![Création du profil tp-test](screenshots/step_1/06-create-profile.png)

### 7. Qu'est-ce que le Dashboard ? Que présente-t-il ?

Le Dashboard Kubernetes est une interface graphique web
permettant de visualiser et d'administrer les ressources
d'un cluster Kubernetes.

Il présente notamment les pods, les déploiements, les services,
les ReplicaSets et les StatefulSets. Il permet également de
consulter l'état des ressources, leurs événements et leurs logs.

![Dashboard Kubernetes](screenshots/step_1/07-dashboard.png)

### 8. Comment accéder au Dashboard de Minikube ?

```bash
minikube dashboard -p tp-test --url
```

Cette commande active le Dashboard et démarre un proxy
permettant d'y accéder depuis un navigateur web.

L'option `--url` affiche l'adresse d'accès sans lancer
automatiquement le navigateur.

![Accès au Dashboard](screenshots/step_1/08-dashboard-access.png)

Le proxy doit rester actif pendant l'utilisation du Dashboard.
Il peut être interrompu avec `Ctrl+C`.

### 9. Lister les nœuds d'un profil

```bash
minikube node list -p tp-test
kubectl --context tp-test get nodes -o wide
```

Le profil `tp-test` possède un unique nœud dont le rôle
est `control-plane`. Son état est `Ready`.

La commande `kubectl get nodes -o wide` permet également
d'obtenir des informations complémentaires, notamment
sa version Kubernetes, son adresse IP, son système
d'exploitation et son runtime de conteneurs.

![Liste des nœuds](screenshots/step_1/09-list-nodes.png)

### 10. Ajouter un nœud à un profil, puis supprimer ce même nœud

Un nouveau nœud worker est ajouté au profil `tp-test` :

```bash
minikube node add -p tp-test
minikube node list -p tp-test
kubectl --context tp-test get nodes
```

Le cluster possède désormais deux nœuds : le nœud
control-plane `tp-test` et le nouveau worker `tp-test-m02`.
Ce dernier est encore dans l'état `NotReady` au moment
de la capture.

![Ajout d'un nœud](screenshots/step_1/10-add-node.png)

Le nouveau nœud est ensuite supprimé :

```bash
minikube node delete tp-test-m02 -p tp-test
minikube node list -p tp-test
kubectl --context tp-test get nodes
```

Après sa suppression, seul le nœud initial subsiste
dans le cluster.

![Suppression d'un nœud](screenshots/step_1/10-delete-node.png)

### 11. Consulter les logs de Minikube

```bash
minikube logs -p tp-test --length=5
```

La commande `minikube logs` permet de consulter les journaux
relatifs au fonctionnement interne de Minikube, notamment
l'historique des commandes exécutées et les informations
de démarrage du cluster.

L'option `--length` permet de limiter le nombre de lignes
récupérées par journal.

![Consultation des logs Minikube](screenshots/step_1/11-minikube-logs.png)

## Gestion des pods et services sous Kubernetes
### 12. Lister les images actuellement en exécution

```bash
minikube image ls
minikube ssh -- "docker ps --format '{{.Image}}'" | sort -u
kubectl get pods -A --field-selector=status.phase=Running -o custom-columns='POD:.metadata.name,IMAGE:.spec.containers[*].image'
```

La commande `minikube image ls` liste les images disponibles
dans l'environnement Minikube.

La commande `docker ps`, exécutée à l'intérieur du nœud
Minikube, permet d'identifier les images utilisées par les
conteneurs en cours d'exécution.

Enfin, kubectl permet d'associer les pods en cours
d'exécution aux noms des images déclarées dans leur
configuration.

![Liste des images](screenshots/step_1/12-container-images.png)

### 13. Lancer une image Nginx en mode impératif

```bash
kubectl create deployment nginx --image=nginx:latest
kubectl rollout status deployment/nginx
kubectl get deployments
kubectl get pods -l app=nginx
```

Un déploiement Nginx est créé en mode impératif,
c'est-à-dire directement à l'aide de kubectl, sans
utiliser de fichier manifeste YAML.

Le déploiement possède un réplica disponible et son
pod est dans l'état `Running`.

![Déploiement Nginx](screenshots/step_1/13-nginx-deployment.png)

### 14. Créer un service permettant d'accéder à Nginx en mode impératif

```bash
kubectl expose deployment nginx --type=NodePort --port=80 --target-port=80
kubectl get services nginx
```

Un service de type `NodePort` est créé en mode impératif
afin de rendre accessible le déploiement Nginx.

Le service possède l'adresse IP interne `10.103.119.59`,
utilise le port 80 et expose l'application sur le port
32471 du nœud Kubernetes.

![Création du service Nginx](screenshots/step_1/14-nginx-service.png)

### 15. Visualiser les informations du pod et du service

```bash
kubectl describe pods -l app=nginx
kubectl describe service nginx
```

La commande `kubectl describe` permet d'obtenir des
informations détaillées sur les ressources Kubernetes.

Le pod Nginx possède l'adresse IP `10.244.0.12` et le
label `app=nginx`. Le service utilise ce même label
comme sélecteur et possède l'endpoint `10.244.0.12:80`.

Le service est donc correctement associé au pod Nginx.

![Informations du pod](screenshots/step_1/15-nginx-pod.png)

![Informations du service](screenshots/step_1/15-nginx-service.png)

### 16. Obtenir l'URL du service

```bash
minikube service nginx --url
```

Cette commande permet d'obtenir une URL d'accès au service
Nginx. Dans notre environnement WSL 2 utilisant le driver
Docker, Minikube établit une redirection locale.

L'adresse retournée est :

http://127.0.0.1:37201

![URL du service Nginx](screenshots/step_1/16-nginx-url.png)

### 17. Exécuter le service dans un navigateur

L'adresse retournée par Minikube est ouverte dans le
navigateur Windows.

La page d'accueil de Nginx s'affiche correctement, ce qui
confirme le bon fonctionnement du déploiement, du service
Kubernetes et de l'accès réseau à l'application.

![Accès à Nginx depuis le navigateur](screenshots/step_1/17-nginx-browser.png)

### 18. Exécuter un shell directement dans le conteneur Nginx

```bash
kubectl exec -it deployment/nginx -- /bin/sh
hostname
pwd
ls -l /usr/share/nginx/html
exit
```

La commande `kubectl exec` permet d'exécuter une commande
directement dans un conteneur Kubernetes.

Les options `-i` et `-t` permettent d'ouvrir une session
interactive. Les commandes exécutées dans le shell
confirment que nous sommes dans le pod Nginx et permettent
de consulter les fichiers servis par le serveur HTTP.

![Exécution d'un shell](screenshots/step_1/18-nginx-shell.png)

### 19. Lister les logs du conteneur Nginx

```bash
kubectl logs deployment/nginx
```

Cette commande permet de consulter les journaux du
conteneur Nginx, notamment ses messages de démarrage
et les requêtes HTTP reçues.

Les journaux contiennent une requête `GET / HTTP/1.1`
ayant obtenu le code de réponse `200`, ce qui confirme
le bon fonctionnement du serveur HTTP.

![Logs Nginx](screenshots/step_1/19-nginx-logs.png)