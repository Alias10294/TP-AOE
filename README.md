# TP AOE — Architecture événementielle sur Kubernetes

TP de mise en œuvre d'une architecture Java, PostgreSQL et Kafka, puis de son déploiement et de sa mise à l'échelle sur Kubernetes.

## Compte rendu

- [Étape 1 — Manipulations Kubernetes avec Minikube](docs/etape1.md)
- [Étape 2, partie 1 — Préparation et conteneurisation des services](docs/etape2-partie1.md)
- [Étape 2, partie 2 — Déploiement sur Kubernetes](docs/etape2-partie2.md)
- [Étape 2, partie 3 — Scalabilité et mesures](docs/etape2-partie3.md)
- [Étape 2, partie 4 — Questions de réflexion](docs/etape2-partie4.md)

## Vérification locale

Depuis la racine du dépôt, avec Docker Engine et Docker Compose disponibles :

```bash
docker compose up -d --build
python3 scripts/smoke_test.py
```

Pour arrêter la stack sans supprimer ses volumes :

```bash
docker compose down
```

Les valeurs de configuration de développement sont définies par défaut dans `compose.yaml`. Les preuves de fonctionnement et les explications techniques figurent dans les comptes rendus.

## Auteur(s)
- Florian Verzele