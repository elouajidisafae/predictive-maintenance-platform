# Étape 2 — Environnement Windows

Installer Git, Python et Docker Desktop. Exécuter le projet depuis PowerShell, avec Docker Desktop réglé sur les conteneurs Linux. Le moteur Docker utilise WSL 2 sur le poste de validation. L’utilisation de PowerShell a été retenue pour les deux membres du groupe.

```powershell
git --version
python --version
docker version
docker compose version
docker run --rm hello-world
docker info --format 'CPU logiques: {{.NCPU}} | RAM en octets: {{.MemTotal}}'
```

Les versions observées étaient Git 2.49.0, Docker 28.5.1 et Docker Compose 2.40.2. Le message `Hello from Docker!` a confirmé le démarrage d’un conteneur Linux depuis PowerShell. Le moteur voyait quatre cœurs logiques et environ 13,7 Gio de RAM. Le dépôt contient le fichier Compose et les Dockerfiles utilisés à [l’étape 3](03_infrastructure.md).
